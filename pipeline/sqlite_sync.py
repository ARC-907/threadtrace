#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""sqlite_sync.py — materialize the date-keyed corpus into a single SQLite index.

The ThreadTrace pipeline writes one ``messages.json`` and one ``events.json``
per calendar date under ``corpus/organized/<YYYY-MM-DD>/``. That layout is
optimal for *incremental* enrichment (each stage reads/writes one date at a
time) but inconvenient for downstream queries that span dates — "how many
party_a messages mentioning topic X across the whole corpus", "every
escalation run in February", and so on.

This module produces an **additive** SQLite materialization at
``<corpus_root>/_index.sqlite``. It is:

* **Read-only of the JSON.** Nothing here mutates ``messages.json`` or
  ``events.json``. The JSONs remain the source of truth; the SQLite index
  is a derived view rebuilt by ``sync_matter()``.
* **Idempotent.** Each ``sync_matter()`` call drops and recreates the
  ``messages`` and ``events`` tables, then re-inserts. Re-running the
  sync after a partial enrichment is safe.
* **Self-contained.** Stdlib-only — no extra dependency beyond what the
  rest of the pipeline already needs. Schema fits the cheat-sheet
  contract; indexes cover the common query patterns (by date, sender,
  topic).
* **Standalone.** ``python pipeline/sqlite_sync.py <matter_dir>`` runs it
  against any matter directory that contains an ``organized/`` subtree.
  Auto-detected layouts:
    - the matter directory IS ``organized/`` (date dirs directly under it)
    - the matter directory CONTAINS ``organized/`` (the usual case)

Schema::

    CREATE TABLE messages (
        date         TEXT NOT NULL,    -- YYYY-MM-DD
        idx          INTEGER NOT NULL, -- 0-based position within the date
        time         TEXT,             -- HH:MM (if available)
        sender       TEXT,             -- "party_a" or "party_b"
        body         TEXT,             -- normalized message text
        from_party   TEXT,             -- "party_a" or NULL
        to_party     TEXT,             -- "party_b" or NULL
        topic        TEXT,             -- pass4.topic_thread topic, if scored
        valence      REAL              -- pass3.valence, if scored
    );

    CREATE TABLE events (
        date              TEXT NOT NULL,    -- YYYY-MM-DD
        type              TEXT NOT NULL,    -- e.g. "escalation", "repair"
        evidence_msg_id   TEXT,             -- "<date>:<idx>" of the trigger
        notes             TEXT              -- short JSON-encoded payload
    );

Indexes: ``messages(date)``, ``messages(sender)``, ``messages(topic)``,
``events(date)``, ``events(type)``.

The ``from_party``/``to_party`` columns are direction-aware: for a message
sent BY party_a, ``from_party = 'party_a'`` and ``to_party = 'party_b'``,
and vice versa. This lets buyers write the obvious queries (``WHERE
to_party = 'party_b'``) without re-deriving direction.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any, Iterable, Optional

# The single, canonical filename for the materialized index. Lives at the
# top of the matter's ``organized/`` directory so it sits beside the
# date-keyed corpus it indexes.
INDEX_FILENAME = "_index.sqlite"

# Schema DDL kept as plain strings so the test suite can introspect them.
_SCHEMA_DDL = [
    """
    CREATE TABLE messages (
        date         TEXT    NOT NULL,
        idx          INTEGER NOT NULL,
        time         TEXT,
        sender       TEXT,
        body         TEXT,
        from_party   TEXT,
        to_party     TEXT,
        topic        TEXT,
        valence      REAL
    )
    """,
    """
    CREATE TABLE events (
        date            TEXT NOT NULL,
        type            TEXT NOT NULL,
        evidence_msg_id TEXT,
        notes           TEXT
    )
    """,
    "CREATE INDEX idx_messages_date    ON messages(date)",
    "CREATE INDEX idx_messages_sender  ON messages(sender)",
    "CREATE INDEX idx_messages_topic   ON messages(topic)",
    "CREATE INDEX idx_events_date      ON events(date)",
    "CREATE INDEX idx_events_type      ON events(type)",
]


# ── Errors ──────────────────────────────────────────────────────────────────
class SqliteSyncError(Exception):
    """Raised when a matter's corpus cannot be materialized."""


# ── Helpers ─────────────────────────────────────────────────────────────────
def _resolve_organized_dir(matter_dir: Path) -> Path:
    """Return the ``organized/`` subtree for *matter_dir*.

    Accepts either layout:
      * *matter_dir* itself contains date directories (``YYYY-MM-DD/``)
      * *matter_dir* contains ``organized/`` which contains the date dirs
    """
    matter_dir = matter_dir.resolve()
    if not matter_dir.is_dir():
        raise SqliteSyncError(f"matter directory does not exist: {matter_dir}")

    # Case 1: matter_dir/organized exists.
    nested = matter_dir / "organized"
    if nested.is_dir():
        return nested

    # Case 2: matter_dir IS the organized root (has date directories under it).
    has_date_dirs = any(
        c.is_dir() and len(c.name) == 10 and c.name[4] == "-" and c.name[7] == "-"
        for c in matter_dir.iterdir()
    )
    if has_date_dirs:
        return matter_dir

    raise SqliteSyncError(
        f"no organized/ subtree under {matter_dir} and no YYYY-MM-DD "
        f"directories directly inside it."
    )


def _safe_load_json(path: Path) -> Optional[dict]:
    """Return parsed JSON from *path* or ``None`` if missing / malformed.

    Malformed JSON is a soft failure: we skip that file rather than abort
    the whole sync. This matches the rest of the pipeline, which treats
    per-date events.json as best-effort and degrades gracefully on partial
    enrichment.
    """
    if not path.is_file():
        return None
    try:
        text = path.read_text(encoding="utf-8")
        if not text.strip():
            return None
        return json.loads(text)
    except (OSError, json.JSONDecodeError):
        return None


def _valence_by_index(events: dict) -> dict[int, float]:
    """Extract per-message valence from a date's events.json."""
    pass3 = events.get("pass3") if isinstance(events, dict) else None
    if not isinstance(pass3, dict):
        return {}
    raw = pass3.get("valence")
    if not isinstance(raw, list):
        return {}
    out: dict[int, float] = {}
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        idx = entry.get("msg_index")
        val = entry.get("valence")
        if isinstance(idx, int) and isinstance(val, (int, float)):
            out[idx] = float(val)
    return out


def _topic_by_index(events: dict) -> dict[int, str]:
    """Extract per-message topic from a date's events.json."""
    pass4 = events.get("pass4") if isinstance(events, dict) else None
    if not isinstance(pass4, dict):
        return {}
    raw = pass4.get("topic_thread")
    if not isinstance(raw, list):
        return {}
    out: dict[int, str] = {}
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        idx = entry.get("msg_index")
        topic = entry.get("topic")
        if isinstance(idx, int) and isinstance(topic, str):
            out[idx] = topic
    return out


def _sender_for(direction: str) -> str:
    """Map a message ``direction`` to a party label.

    ``"from"`` → ``"party_a"`` (counterparty / inbound).
    ``"to"``   → ``"party_b"`` (primary / outbound).
    Anything else maps to an empty string so the row stays loadable.
    """
    if direction == "from":
        return "party_a"
    if direction == "to":
        return "party_b"
    return ""


def _from_to(sender: str) -> tuple[Optional[str], Optional[str]]:
    """Resolve sender to (from_party, to_party). Symmetric two-party model."""
    if sender == "party_a":
        return "party_a", "party_b"
    if sender == "party_b":
        return "party_b", "party_a"
    return None, None


# ── Row builders ────────────────────────────────────────────────────────────
def _iter_message_rows(date: str, messages: dict, events: Optional[dict]) -> Iterable[tuple]:
    """Yield ``messages`` table rows for one date."""
    raw_msgs = messages.get("messages") if isinstance(messages, dict) else None
    if not isinstance(raw_msgs, list):
        return

    val_map = _valence_by_index(events or {})
    topic_map = _topic_by_index(events or {})

    for m in raw_msgs:
        if not isinstance(m, dict):
            continue
        idx = m.get("idx")
        if not isinstance(idx, int):
            continue
        sender = _sender_for(m.get("direction", ""))
        from_p, to_p = _from_to(sender)
        yield (
            date,
            idx,
            m.get("time"),
            sender or None,
            m.get("body", ""),
            from_p,
            to_p,
            topic_map.get(idx),
            val_map.get(idx),
        )


def _iter_event_rows(date: str, events: dict) -> Iterable[tuple]:
    """Yield ``events`` table rows for one date.

    We cover the event shapes the v0.1 pipeline produces: escalation runs,
    repair sequences, and demand-withdraw pairs. Each row's ``notes`` field
    is a JSON-encoded payload of the original record so downstream queries
    can pull richer detail without re-reading the JSON files.
    """
    pass3 = events.get("pass3") if isinstance(events, dict) else None
    pass4 = events.get("pass4") if isinstance(events, dict) else None

    def _evidence_id(idx: Any) -> Optional[str]:
        return f"{date}:{idx}" if isinstance(idx, int) else None

    if isinstance(pass3, dict):
        for esc in pass3.get("escalations", []) or []:
            if not isinstance(esc, dict):
                continue
            yield (
                date,
                "escalation",
                _evidence_id(esc.get("start_index")),
                json.dumps(esc, ensure_ascii=False),
            )
        # Repair sequences live under either "repairs" or "repair_sequences"
        # depending on enrichment vintage; pick up both for resilience.
        for repair_key in ("repairs", "repair_sequences"):
            for rep in pass3.get(repair_key, []) or []:
                if not isinstance(rep, dict):
                    continue
                yield (
                    date,
                    "repair",
                    _evidence_id(rep.get("trigger_index") or rep.get("repair_index")),
                    json.dumps(rep, ensure_ascii=False),
                )

    if isinstance(pass4, dict):
        for dw in pass4.get("demand_withdraw", []) or []:
            if not isinstance(dw, dict):
                continue
            yield (
                date,
                "demand_withdraw",
                _evidence_id(dw.get("stimulus_index")),
                json.dumps(dw, ensure_ascii=False),
            )


# ── Public API ──────────────────────────────────────────────────────────────
def sync_matter(matter_dir: Path | str) -> dict:
    """Materialize *matter_dir*'s corpus into ``_index.sqlite``.

    The sync is destructive at the table level (DROP + CREATE + INSERT)
    and idempotent in effect — re-running produces the same database. The
    database file itself is created if missing and overwritten in place
    otherwise.

    Returns a stats dict with ``messages``, ``events``, ``dates``,
    ``index_path``.
    """
    matter_dir = Path(matter_dir)
    organized = _resolve_organized_dir(matter_dir)
    db_path = organized / INDEX_FILENAME

    # Find every YYYY-MM-DD directory under organized/.
    date_dirs = sorted(
        d for d in organized.iterdir()
        if d.is_dir() and len(d.name) == 10 and d.name[4] == "-" and d.name[7] == "-"
    )

    # Drop+create-rebuild gives us "newly correct" rather than "merge with
    # stale rows from a prior partial sync". With small corpora (every v0.1
    # matter we have seen is < 50k rows) this is fast and unambiguous.
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.executescript("DROP TABLE IF EXISTS messages; DROP TABLE IF EXISTS events;")
        for stmt in _SCHEMA_DDL:
            conn.execute(stmt)

        msg_total = 0
        evt_total = 0
        for date_dir in date_dirs:
            date = date_dir.name
            messages = _safe_load_json(date_dir / "messages.json") or {}
            events = _safe_load_json(date_dir / "events.json") or {}

            msg_rows = list(_iter_message_rows(date, messages, events))
            if msg_rows:
                conn.executemany(
                    "INSERT INTO messages (date, idx, time, sender, body, "
                    "from_party, to_party, topic, valence) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    msg_rows,
                )
                msg_total += len(msg_rows)

            evt_rows = list(_iter_event_rows(date, events))
            if evt_rows:
                conn.executemany(
                    "INSERT INTO events (date, type, evidence_msg_id, notes) "
                    "VALUES (?, ?, ?, ?)",
                    evt_rows,
                )
                evt_total += len(evt_rows)

        conn.commit()
    finally:
        conn.close()

    return {
        "messages": msg_total,
        "events": evt_total,
        "dates": len(date_dirs),
        "index_path": str(db_path),
    }


# ── CLI ─────────────────────────────────────────────────────────────────────
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Materialize a ThreadTrace matter's date-keyed corpus into a "
            "queryable SQLite index. Additive — does not modify the source JSON."
        )
    )
    parser.add_argument(
        "matter_dir",
        type=Path,
        help="Path to a matter directory (or an organized/ subtree directly).",
    )
    args = parser.parse_args(argv)

    try:
        stats = sync_matter(args.matter_dir)
    except SqliteSyncError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(f"  Wrote {stats['index_path']}")
    print(f"  Dates:    {stats['dates']:,}")
    print(f"  Messages: {stats['messages']:,}")
    print(f"  Events:   {stats['events']:,}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
