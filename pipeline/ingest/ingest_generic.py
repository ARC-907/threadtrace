#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ingest_generic.py — generic CSV / TXT / PDF ingest adapter.

Normalizes an arbitrary two-party communication export into ThreadTrace's
date-keyed corpus: one ``messages.json`` per calendar date.

This is the *generic* ingest path — it has no knowledge of a specific export
format. For structured SMS-style exports use the ``step1``–``step9`` reference
adapter instead.

Supported inputs (detected by file extension):

  * **CSV** — columns ``timestamp,sender,body``. Header names are matched
    tolerantly: ``date`` / ``time`` (a split timestamp), ``from`` / ``author``
    (sender), ``message`` / ``text`` (body).
  * **TXT** — one message per line, or blank-line-separated blocks. Each
    message is parsed best-effort as ``<timestamp> - <sender>: <body>``.
  * **PDF** — text is extracted with ``pypdf`` and then parsed as TXT.

Output schema (``<out>/<YYYY-MM-DD>/messages.json``) — see Phase 5 spec::

    {
      "date": "2026-01-12",
      "messages": [
        {"idx": 0, "time": "09:14", "direction": "from", "type": "text", "body": "..."}
      ]
    }

  * ``direction``: ``"from"`` = Party A (counterparty); ``"to"`` = Party B
    (primary). The ``--primary`` sender (or, absent that, the sender matching
    the ``party_b`` config display name) maps to ``"to"``; the other distinct
    sender maps to ``"from"``. With exactly two senders and no hint, the
    mapping is deterministic (sorted order, last = primary) and a warning is
    printed.
  * ``idx``: 0-based index within the date. ``time``: ``HH:MM`` 24-hour.

CLI::

    python pipeline/ingest/ingest_generic.py <input> [--out <dir>] [--primary <name>]

``--out`` defaults to ``corpus_root()`` from config.

Programmatic use (what the tests call)::

    from ingest_generic import ingest
    stats = ingest(input_path, out_dir, primary="Acme Corp")

Dependencies: Python 3.10+ standard library, plus ``pypdf`` for PDF input.
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

# ── Config import ───────────────────────────────────────────────────────────
# Standalone-script pattern: put pipeline/ on sys.path so _config is importable.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
try:  # pragma: no cover - config is optional for pure programmatic use
    from _config import corpus_root, party_name
except Exception:  # pragma: no cover - missing config must not break ingest()
    corpus_root = None  # type: ignore[assignment]
    party_name = None  # type: ignore[assignment]


# ── Header-variant aliases (lowercased) ─────────────────────────────────────
_TIMESTAMP_KEYS = ("timestamp", "datetime", "date_time", "sent", "sent_at", "when")
_DATE_KEYS = ("date", "day")
_TIME_KEYS = ("time", "clock")
_SENDER_KEYS = ("sender", "from", "author", "name", "speaker", "user", "party")
_BODY_KEYS = ("body", "message", "text", "content", "msg")

# Accepted timestamp layouts, tried in order.
_TS_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%Y %H:%M",
    "%m/%d/%y %H:%M",
    "%d/%m/%Y %H:%M",
    "%Y-%m-%d %I:%M %p",
    "%m/%d/%Y %I:%M %p",
)
_DATE_ONLY_FORMATS = ("%Y-%m-%d", "%Y/%m/%d", "%m/%d/%Y", "%m/%d/%y", "%d/%m/%Y")
_TIME_ONLY_FORMATS = ("%H:%M:%S", "%H:%M", "%I:%M %p", "%I:%M:%S %p")

# TXT line: "<timestamp> - <sender>: <body>". The timestamp half is anything
# up to the first " - "; the sender is up to the first ": " after that.
_TXT_LINE_RE = re.compile(
    r"^\s*(?P<ts>.+?)\s+-\s+(?P<sender>[^:]+?):\s*(?P<body>.*)$",
    re.DOTALL,
)


# ── Errors ──────────────────────────────────────────────────────────────────
class IngestError(Exception):
    """Raised for malformed input the adapter cannot recover from."""


# ── Timestamp parsing ───────────────────────────────────────────────────────
def _parse_timestamp(raw: str) -> datetime | None:
    """Parse a combined date+time string into a datetime, or None."""
    raw = raw.strip()
    if not raw:
        return None
    for fmt in _TS_FORMATS:
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue
    # Date-only fallback (time defaults to 00:00).
    for fmt in _DATE_ONLY_FORMATS:
        try:
            return datetime.strptime(raw, fmt)
        except ValueError:
            continue
    return None


def _parse_date_and_time(date_raw: str, time_raw: str) -> datetime | None:
    """Parse a split date column + time column into one datetime."""
    date_raw = (date_raw or "").strip()
    time_raw = (time_raw or "").strip()
    if not date_raw:
        return None
    date_part = None
    for fmt in _DATE_ONLY_FORMATS:
        try:
            date_part = datetime.strptime(date_raw, fmt)
            break
        except ValueError:
            continue
    if date_part is None:
        # Maybe the "date" column already carries a full timestamp.
        return _parse_timestamp(date_raw)
    if not time_raw:
        return date_part
    for fmt in _TIME_ONLY_FORMATS:
        try:
            t = datetime.strptime(time_raw, fmt)
            return date_part.replace(hour=t.hour, minute=t.minute, second=t.second)
        except ValueError:
            continue
    return date_part  # time unparseable -> keep midnight


def _date_key(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d")


def _time_key(dt: datetime) -> str:
    return dt.strftime("%H:%M")


# ── Raw-record extraction ───────────────────────────────────────────────────
# A "raw record" is a dict: {"dt": datetime, "sender": str, "body": str}.

def _read_csv(path: Path) -> list[dict]:
    """Parse a CSV export into raw records, tolerating header-name variants."""
    text = path.read_text(encoding="utf-8-sig", errors="replace")
    reader = csv.reader(text.splitlines())
    rows = list(reader)
    if not rows:
        raise IngestError(f"CSV is empty: {path}")

    header = [h.strip().lower() for h in rows[0]]
    n_cols = len(header)
    # Map a canonical lowercased name -> the actual column index.
    fieldmap = {name: idx for idx, name in enumerate(header)}

    ts_col = next((fieldmap[k] for k in _TIMESTAMP_KEYS if k in fieldmap), None)
    date_col = next((fieldmap[k] for k in _DATE_KEYS if k in fieldmap), None)
    time_col = next((fieldmap[k] for k in _TIME_KEYS if k in fieldmap), None)
    sender_col = next((fieldmap[k] for k in _SENDER_KEYS if k in fieldmap), None)
    body_col = next((fieldmap[k] for k in _BODY_KEYS if k in fieldmap), None)

    if sender_col is None or body_col is None or (ts_col is None and date_col is None):
        raise IngestError(
            f"CSV {path.name}: could not find sender/body/timestamp columns "
            f"in header {header!r}. Expected something like "
            "'timestamp,sender,body' (date/time, author, text also accepted)."
        )

    # When the body is the last column, an export may leave an unquoted comma
    # inside the message text — csv.reader then splits the body into several
    # trailing fields. If body is rightmost, rejoin everything past it so such
    # rows are not silently truncated. (Properly-quoted bodies are unaffected:
    # they arrive as a single field and there is nothing to rejoin.)
    body_is_last = body_col == n_cols - 1

    records: list[dict] = []
    for row in rows[1:]:
        if not any(cell.strip() for cell in row):
            continue  # entirely blank row
        if ts_col is not None and ts_col < len(row):
            dt = _parse_timestamp(row[ts_col])
        else:
            d = row[date_col] if date_col is not None and date_col < len(row) else ""
            t = row[time_col] if time_col is not None and time_col < len(row) else ""
            dt = _parse_date_and_time(d, t)
        sender = row[sender_col].strip() if sender_col < len(row) else ""
        if body_is_last and len(row) > body_col:
            # Rejoin any fields the parser split off the unquoted body comma.
            body = ",".join(row[body_col:]).strip()
        elif body_col < len(row):
            body = row[body_col].strip()
        else:
            body = ""
        if dt is None or not sender or not body:
            continue  # skip un-dated, un-attributed, or empty rows
        records.append({"dt": dt, "sender": sender, "body": body})
    return records


def _read_txt(text: str) -> list[dict]:
    """Parse plain-text content into raw records.

    Handles both layouts:
      * one message per line, and
      * blank-line-separated blocks (a block may span multiple lines; only
        the first line carries the ``timestamp - sender:`` header).
    """
    records: list[dict] = []
    # Split into blocks on blank lines; each block is parsed as one message
    # whose header is its first line. A single-line-per-message file is just
    # the degenerate case of one line per block.
    blocks = re.split(r"\n\s*\n", text)
    for block in blocks:
        lines = block.splitlines()
        for i, line in enumerate(lines):
            if not line.strip():
                continue
            m = _TXT_LINE_RE.match(line)
            if not m:
                # A continuation line of the preceding message body.
                if records and i > 0:
                    records[-1]["body"] += "\n" + line.strip()
                continue
            dt = _parse_timestamp(m.group("ts"))
            if dt is None:
                if records and i > 0:
                    records[-1]["body"] += "\n" + line.strip()
                continue
            sender = m.group("sender").strip()
            body = m.group("body").strip()
            if not sender or not body:
                continue
            records.append({"dt": dt, "sender": sender, "body": body})
    return records


def _read_pdf(path: Path) -> list[dict]:
    """Extract text from a PDF with pypdf, then parse it as TXT."""
    try:
        from pypdf import PdfReader
    except ImportError as exc:  # pragma: no cover - dependency guard
        raise IngestError(
            "PDF ingest requires the 'pypdf' package "
            "(`pip install pypdf`, already in requirements.txt)."
        ) from exc
    reader = PdfReader(str(path))
    pages = [(page.extract_text() or "") for page in reader.pages]
    return _read_txt("\n".join(pages))


_FORMAT_READERS = {
    ".csv": "csv",
    ".txt": "txt",
    ".text": "txt",
    ".pdf": "pdf",
}


# ── Sender -> direction mapping ─────────────────────────────────────────────
def _norm(name: str) -> str:
    """Normalize a sender name for case/whitespace-insensitive comparison."""
    return re.sub(r"\s+", " ", name.strip().lower())


def _resolve_directions(senders: list[str], primary: str | None) -> tuple[dict, bool]:
    """Map distinct sender names to ``"to"`` / ``"from"``.

    ``"to"`` = primary (Party B); ``"from"`` = counterparty (Party A).

    Returns ``(mapping, guessed)`` where ``guessed`` is True when the primary
    had to be inferred deterministically (no ``--primary`` and no config match).
    """
    distinct = sorted(set(senders))  # deterministic order
    mapping: dict[str, str] = {}

    # 1. Explicit --primary hint, matched case-insensitively.
    primary_norm = _norm(primary) if primary else None

    # 2. Fall back to the party_b config display name.
    if primary_norm is None and party_name is not None:
        try:
            cfg_primary = party_name("party_b")
            if cfg_primary and _norm(cfg_primary) in {_norm(s) for s in distinct}:
                primary_norm = _norm(cfg_primary)
        except Exception:
            pass  # config absent / unparsable -> fall through to guessing

    matched_primary = None
    if primary_norm is not None:
        for s in distinct:
            if _norm(s) == primary_norm:
                matched_primary = s
                break

    guessed = False
    if matched_primary is None and len(distinct) >= 2:
        # No hint (or hint did not match a known sender): deterministic guess.
        # Sorted order; the alphabetically-last sender is treated as primary.
        matched_primary = distinct[-1]
        guessed = True

    for s in distinct:
        mapping[s] = "to" if s == matched_primary else "from"
    return mapping, guessed


# ── Public API ──────────────────────────────────────────────────────────────
def ingest(input_path, out_dir, primary: str | None = None) -> dict:
    """Ingest a communication export into the date-keyed corpus.

    Parameters
    ----------
    input_path : str | Path
        The CSV / TXT / PDF export to ingest.
    out_dir : str | Path
        Destination corpus root. One ``<YYYY-MM-DD>/messages.json`` is written
        per calendar date found.
    primary : str | None
        Display name of the primary party (Party B). Its messages get
        ``direction = "to"``; the other sender gets ``"from"``. Matched
        case/whitespace-insensitively. If omitted, falls back to the
        ``party_b`` config name, then to a deterministic sorted-order guess.

    Returns
    -------
    dict
        Stats: ``format``, ``total_messages``, ``total_dates``, ``date_range``,
        ``senders`` (name -> direction map), ``mapping_guessed``, and
        ``out_dir``.
    """
    input_path = Path(input_path)
    out_dir = Path(out_dir)

    if not input_path.exists():
        raise FileNotFoundError(f"Input file does not exist: {input_path}")

    ext = input_path.suffix.lower()
    fmt = _FORMAT_READERS.get(ext)
    if fmt is None:
        raise ValueError(
            f"Unsupported input extension {ext!r}. "
            f"Supported: {', '.join(sorted(_FORMAT_READERS))}."
        )

    # 1. Extract raw records.
    if fmt == "csv":
        records = _read_csv(input_path)
    elif fmt == "txt":
        records = _read_txt(input_path.read_text(encoding="utf-8", errors="replace"))
    else:  # pdf
        records = _read_pdf(input_path)

    if not records:
        raise IngestError(
            f"No messages could be parsed from {input_path.name}. "
            "Check the format (CSV needs timestamp/sender/body columns; "
            "TXT/PDF need '<timestamp> - <sender>: <body>' lines)."
        )

    # 2. Resolve sender -> direction.
    all_senders = [r["sender"] for r in records]
    direction_map, guessed = _resolve_directions(all_senders, primary)

    # 3. Group by calendar date, sorted chronologically within each date.
    by_date: dict[str, list[dict]] = defaultdict(list)
    for r in records:
        by_date[_date_key(r["dt"])].append(r)

    total_messages = 0
    for date_str in sorted(by_date):
        day_records = sorted(by_date[date_str], key=lambda r: r["dt"])
        messages = []
        for idx, r in enumerate(day_records):
            messages.append({
                "idx": idx,
                "time": _time_key(r["dt"]),
                "direction": direction_map.get(r["sender"], "from"),
                "type": "text",
                "body": r["body"],
            })
        date_dir = out_dir / date_str
        date_dir.mkdir(parents=True, exist_ok=True)
        payload = {"date": date_str, "messages": messages}
        (date_dir / "messages.json").write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        total_messages += len(messages)

    sorted_dates = sorted(by_date)
    if guessed:
        guessed_primary = next(
            (s for s, d in direction_map.items() if d == "to"), None
        )
        print(
            "  WARNING: no --primary given and no config match — guessed "
            f"primary party deterministically: {guessed_primary!r} -> 'to'. "
            "Pass --primary to be explicit."
        )

    return {
        "format": fmt,
        "input": str(input_path),
        "out_dir": str(out_dir),
        "total_messages": total_messages,
        "total_dates": len(sorted_dates),
        "date_range": [sorted_dates[0], sorted_dates[-1]] if sorted_dates else [],
        "senders": direction_map,
        "mapping_guessed": guessed,
    }


# ── CLI ─────────────────────────────────────────────────────────────────────
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generic CSV/TXT/PDF ingest adapter — normalize a "
                    "two-party communication export into the date-keyed corpus."
    )
    parser.add_argument("input", type=Path, help="CSV, TXT, or PDF export to ingest.")
    parser.add_argument(
        "--out", type=Path, default=None,
        help="Output corpus root. Defaults to corpus_root() from config.",
    )
    parser.add_argument(
        "--primary", type=str, default=None,
        help="Display name of the primary party (Party B). Its messages get "
             "direction 'to'. Defaults to the party_b config name.",
    )
    args = parser.parse_args(argv)

    out_dir = args.out
    if out_dir is None:
        if corpus_root is None:
            parser.error(
                "No --out given and config is unavailable; pass --out explicitly."
            )
        out_dir = corpus_root()

    print("=" * 65)
    print("  Generic Ingest Adapter")
    print("=" * 65)
    print(f"  Input:  {args.input}")
    print(f"  Output: {out_dir}")
    print()

    try:
        stats = ingest(args.input, out_dir, primary=args.primary)
    except (FileNotFoundError, ValueError, IngestError) as exc:
        print(f"ERROR: {exc}")
        return 1

    print(f"  Format:        {stats['format']}")
    print(f"  Messages:      {stats['total_messages']:,}")
    print(f"  Dates:         {stats['total_dates']:,}")
    if stats["date_range"]:
        print(f"  Date range:    {stats['date_range'][0]} -> {stats['date_range'][1]}")
    print("  Sender -> direction:")
    for sender, direction in sorted(stats["senders"].items()):
        print(f"    {sender!r}: {direction}")
    print()
    print(f"  Done. Corpus written to {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
