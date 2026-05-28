# -*- coding: utf-8 -*-
"""Tests for pipeline/ingest/ingest_generic.py — the generic CSV/TXT/PDF
ingest adapter (Phase 5 spec, Module 1).

All corpus I/O goes through pytest's ``tmp_path`` — the real ``corpus/`` is
never touched. The module under test is imported by inserting its directory
on ``sys.path``, the same pattern the pipeline scripts use.
"""
import json
import sys
from pathlib import Path

import pytest

# ── Import the module under test ────────────────────────────────────────────
# pipeline/ingest/ holds the module; pipeline/ holds _config.py. Both must be
# importable (ingest_generic imports _config).
_INGEST_DIR = Path(__file__).resolve().parents[1] / "pipeline" / "ingest"
_PIPELINE_DIR = Path(__file__).resolve().parents[1] / "pipeline"
for _p in (str(_INGEST_DIR), str(_PIPELINE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import ingest_generic  # noqa: E402


# ── Fixtures ────────────────────────────────────────────────────────────────

# Two senders, three calendar dates, canonical CSV header.
CSV_CANONICAL = (
    "timestamp,sender,body\n"
    "2026-01-12 09:14,Acme Corp,Kickoff looks good.\n"
    "2026-01-12 09:40,Beacon LLC,Thanks — excited to start.\n"
    "2026-01-12 10:02,Acme Corp,We will send weekly updates.\n"
    "2026-01-20 11:05,Beacon LLC,Any progress to report?\n"
    "2026-02-02 16:48,Acme Corp,Slight delay on the milestone.\n"
)

# Header-variant CSV: date/time split, author instead of sender, text instead
# of body. The adapter must tolerate these.
CSV_VARIANT_HEADERS = (
    "date,time,author,text\n"
    "2026-03-01,08:30,Acme Corp,Revised plan attached.\n"
    "2026-03-01,09:15,Beacon LLC,Reviewing now.\n"
)

# TXT: "timestamp - sender: body", one message per line.
TXT_LINE_PER_MSG = (
    "2026-01-12 09:14 - Acme Corp: Kickoff looks good.\n"
    "2026-01-12 09:40 - Beacon LLC: Thanks, excited to start.\n"
    "2026-01-13 10:00 - Acme Corp: Following up on the deck.\n"
)

# TXT: blank-line-separated blocks.
TXT_BLOCK = (
    "2026-01-12 09:14 - Acme Corp: Kickoff looks good.\n"
    "\n"
    "2026-01-12 09:40 - Beacon LLC: Thanks, excited to start.\n"
)


def _write(tmp_path: Path, name: str, content: str) -> Path:
    p = tmp_path / name
    p.write_text(content, encoding="utf-8")
    return p


def _read_messages(out_dir: Path, date: str) -> dict:
    return json.loads((out_dir / date / "messages.json").read_text(encoding="utf-8"))


# ── CSV ─────────────────────────────────────────────────────────────────────

def test_csv_groups_messages_by_date(tmp_path):
    """A CSV with three dates yields one folder + messages.json per date."""
    src = _write(tmp_path, "in.csv", CSV_CANONICAL)
    out = tmp_path / "corpus"

    ingest_generic.ingest(src, out, primary="Beacon LLC")

    assert (out / "2026-01-12" / "messages.json").exists()
    assert (out / "2026-01-20" / "messages.json").exists()
    assert (out / "2026-02-02" / "messages.json").exists()

    jan12 = _read_messages(out, "2026-01-12")
    assert jan12["date"] == "2026-01-12"
    assert len(jan12["messages"]) == 3


def test_csv_output_schema(tmp_path):
    """Each message has the exact messages.json schema fields."""
    src = _write(tmp_path, "in.csv", CSV_CANONICAL)
    out = tmp_path / "corpus"
    ingest_generic.ingest(src, out, primary="Beacon LLC")

    jan12 = _read_messages(out, "2026-01-12")
    assert set(jan12.keys()) >= {"date", "messages"}

    for i, msg in enumerate(jan12["messages"]):
        assert set(msg.keys()) >= {"idx", "time", "direction", "type", "body"}
        assert msg["idx"] == i                       # 0-based, in order
        assert msg["direction"] in ("from", "to")
        assert msg["type"] == "text"
        # time is HH:MM 24-hour
        hh, mm = msg["time"].split(":")
        assert len(hh) == 2 and len(mm) == 2
        assert 0 <= int(hh) <= 23 and 0 <= int(mm) <= 59

    # Messages are time-ordered within the date.
    times = [m["time"] for m in jan12["messages"]]
    assert times == sorted(times)


def test_csv_sender_to_direction_mapping_with_primary(tmp_path):
    """The --primary sender maps to 'to'; the other sender maps to 'from'."""
    src = _write(tmp_path, "in.csv", CSV_CANONICAL)
    out = tmp_path / "corpus"
    ingest_generic.ingest(src, out, primary="Beacon LLC")

    jan12 = _read_messages(out, "2026-01-12")
    by_body = {m["body"]: m["direction"] for m in jan12["messages"]}
    # Beacon LLC is primary -> "to"
    assert by_body["Thanks — excited to start."] == "to"
    # Acme Corp is the other party -> "from"
    assert by_body["Kickoff looks good."] == "from"
    assert by_body["We will send weekly updates."] == "from"


def test_csv_primary_matches_case_insensitively(tmp_path):
    """--primary matching is case/whitespace-insensitive."""
    src = _write(tmp_path, "in.csv", CSV_CANONICAL)
    out = tmp_path / "corpus"
    ingest_generic.ingest(src, out, primary="  beacon llc  ")

    jan12 = _read_messages(out, "2026-01-12")
    by_body = {m["body"]: m["direction"] for m in jan12["messages"]}
    assert by_body["Thanks — excited to start."] == "to"


def test_csv_tolerates_header_variants(tmp_path):
    """date/time/author/text headers are accepted as timestamp/sender/body."""
    src = _write(tmp_path, "in.csv", CSV_VARIANT_HEADERS)
    out = tmp_path / "corpus"
    ingest_generic.ingest(src, out, primary="Beacon LLC")

    mar01 = _read_messages(out, "2026-03-01")
    assert len(mar01["messages"]) == 2
    bodies = {m["body"] for m in mar01["messages"]}
    assert "Revised plan attached." in bodies
    assert mar01["messages"][0]["time"] == "08:30"


def test_csv_deterministic_mapping_without_hint(tmp_path):
    """With two senders and no --primary, mapping is deterministic (sorted):
    the alphabetically-later sender becomes 'to' (the primary)."""
    src = _write(tmp_path, "in.csv", CSV_CANONICAL)
    out = tmp_path / "corpus"
    stats = ingest_generic.ingest(src, out, primary=None)

    jan12 = _read_messages(out, "2026-01-12")
    by_body = {m["body"]: m["direction"] for m in jan12["messages"]}
    # sorted(["Acme Corp", "Beacon LLC"]) -> Acme first (from), Beacon last (to)
    assert by_body["Kickoff looks good."] == "from"
    assert by_body["Thanks — excited to start."] == "to"
    # A warning is surfaced in stats when mapping was guessed.
    assert stats.get("mapping_guessed") is True


# ── TXT ─────────────────────────────────────────────────────────────────────

def test_txt_one_message_per_line(tmp_path):
    """TXT with one 'timestamp - sender: body' message per line parses."""
    src = _write(tmp_path, "in.txt", TXT_LINE_PER_MSG)
    out = tmp_path / "corpus"
    stats = ingest_generic.ingest(src, out, primary="Beacon LLC")

    assert (out / "2026-01-12" / "messages.json").exists()
    assert (out / "2026-01-13" / "messages.json").exists()

    jan12 = _read_messages(out, "2026-01-12")
    assert len(jan12["messages"]) == 2
    by_body = {m["body"]: m["direction"] for m in jan12["messages"]}
    assert by_body["Kickoff looks good."] == "from"
    assert by_body["Thanks, excited to start."] == "to"
    assert stats["total_messages"] == 3


def test_txt_blank_line_separated_blocks(tmp_path):
    """TXT with blank-line-separated blocks parses the same way."""
    src = _write(tmp_path, "in.txt", TXT_BLOCK)
    out = tmp_path / "corpus"
    ingest_generic.ingest(src, out, primary="Beacon LLC")

    jan12 = _read_messages(out, "2026-01-12")
    assert len(jan12["messages"]) == 2
    assert jan12["messages"][0]["time"] == "09:14"


def test_txt_schema(tmp_path):
    """TXT output obeys the same messages.json schema as CSV."""
    src = _write(tmp_path, "in.txt", TXT_LINE_PER_MSG)
    out = tmp_path / "corpus"
    ingest_generic.ingest(src, out, primary="Beacon LLC")

    jan12 = _read_messages(out, "2026-01-12")
    for i, msg in enumerate(jan12["messages"]):
        assert set(msg.keys()) >= {"idx", "time", "direction", "type", "body"}
        assert msg["idx"] == i
        assert msg["direction"] in ("from", "to")


# ── PDF ─────────────────────────────────────────────────────────────────────

def _make_pdf(path: Path, text: str) -> Path:
    """Write a minimal real PDF whose extracted text is ``text``.

    Uses pypdf to build the file so the test exercises the same extraction
    path the adapter uses. Skips if pypdf is unavailable.
    """
    pypdf = pytest.importorskip("pypdf")
    try:
        from pypdf import PdfWriter
        from reportlab.pdfgen import canvas  # type: ignore
        from reportlab.lib.pagesizes import letter
    except ImportError:
        canvas = None

    if canvas is not None:
        c = canvas.Canvas(str(path), pagesize=letter)
        y = 740
        for line in text.splitlines():
            c.drawString(40, y, line)
            y -= 16
        c.save()
        return path

    # No reportlab: hand-build a PDF with a text stream pypdf can extract.
    lines = text.splitlines()
    stream_lines = ["BT", "/F1 12 Tf", "40 740 Td", "14 TL"]
    for ln in lines:
        esc = ln.replace("\\", r"\\").replace("(", r"\(").replace(")", r"\)")
        stream_lines.append(f"({esc}) Tj")
        stream_lines.append("T*")
    stream_lines.append("ET")
    content = "\n".join(stream_lines).encode("latin-1")

    objs = []
    objs.append(b"<< /Type /Catalog /Pages 2 0 R >>")
    objs.append(b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>")
    objs.append(
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
        b"/Resources << /Font << /F1 5 0 R >> >> /Contents 4 0 R >>"
    )
    objs.append(
        b"<< /Length " + str(len(content)).encode() + b" >>\nstream\n"
        + content + b"\nendstream"
    )
    objs.append(b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")

    pdf = b"%PDF-1.4\n"
    offsets = []
    for i, body in enumerate(objs, start=1):
        offsets.append(len(pdf))
        pdf += f"{i} 0 obj\n".encode() + body + b"\nendobj\n"
    xref_pos = len(pdf)
    pdf += b"xref\n"
    pdf += f"0 {len(objs) + 1}\n".encode()
    pdf += b"0000000000 65535 f \n"
    for off in offsets:
        pdf += f"{off:010d} 00000 n \n".encode()
    pdf += b"trailer\n"
    pdf += f"<< /Size {len(objs) + 1} /Root 1 0 R >>\n".encode()
    pdf += b"startxref\n"
    pdf += f"{xref_pos}\n".encode()
    pdf += b"%%EOF"
    path.write_bytes(pdf)
    return path


def test_pdf_ingest(tmp_path):
    """A PDF whose text is 'timestamp - sender: body' lines is ingested via
    pypdf text extraction."""
    pdf_text = (
        "2026-01-12 09:14 - Acme Corp: Kickoff looks good.\n"
        "2026-01-12 09:40 - Beacon LLC: Thanks, excited to start.\n"
        "2026-01-14 08:00 - Acme Corp: One more note.\n"
    )
    src = _make_pdf(tmp_path / "in.pdf", pdf_text)
    out = tmp_path / "corpus"
    stats = ingest_generic.ingest(src, out, primary="Beacon LLC")

    assert (out / "2026-01-12" / "messages.json").exists()
    jan12 = _read_messages(out, "2026-01-12")
    assert len(jan12["messages"]) == 2
    by_body = {m["body"]: m["direction"] for m in jan12["messages"]}
    assert by_body["Kickoff looks good."] == "from"
    assert by_body["Thanks, excited to start."] == "to"
    assert stats["total_messages"] == 3
    assert stats["total_dates"] == 2


# ── Stats / return value ────────────────────────────────────────────────────

def test_ingest_returns_stats(tmp_path):
    """ingest() returns a stats dict describing what it wrote."""
    src = _write(tmp_path, "in.csv", CSV_CANONICAL)
    out = tmp_path / "corpus"
    stats = ingest_generic.ingest(src, out, primary="Beacon LLC")

    assert isinstance(stats, dict)
    assert stats["total_messages"] == 5
    assert stats["total_dates"] == 3
    assert stats["format"] == "csv"
    assert stats["date_range"] == ["2026-01-12", "2026-02-02"]
    # senders -> direction map is reported
    assert stats["senders"]["Beacon LLC"] == "to"
    assert stats["senders"]["Acme Corp"] == "from"


# ── Edge cases ──────────────────────────────────────────────────────────────

def test_unsupported_extension_raises(tmp_path):
    """An unknown file extension is a clear error."""
    src = _write(tmp_path, "in.docx", "not really a docx")
    out = tmp_path / "corpus"
    with pytest.raises(ValueError):
        ingest_generic.ingest(src, out, primary="Beacon LLC")


def test_missing_input_raises(tmp_path):
    """A nonexistent input path raises FileNotFoundError."""
    out = tmp_path / "corpus"
    with pytest.raises(FileNotFoundError):
        ingest_generic.ingest(tmp_path / "nope.csv", out, primary="x")


def test_single_sender_does_not_crash(tmp_path):
    """A corpus with only one sender still ingests; that sender maps to 'from'
    (no primary identified)."""
    csv = (
        "timestamp,sender,body\n"
        "2026-01-12 09:14,Acme Corp,Only one party here.\n"
        "2026-01-12 09:40,Acme Corp,Still just me.\n"
    )
    src = _write(tmp_path, "in.csv", csv)
    out = tmp_path / "corpus"
    stats = ingest_generic.ingest(src, out, primary=None)

    jan12 = _read_messages(out, "2026-01-12")
    assert {m["direction"] for m in jan12["messages"]} == {"from"}
    assert stats["total_messages"] == 2


def test_csv_unquoted_comma_in_body_is_preserved(tmp_path):
    """When the body is the last column and contains an unquoted comma, the
    full body is preserved (not truncated at the comma)."""
    csv = (
        "timestamp,sender,body\n"
        "2026-01-12 09:14,Acme Corp,We read it differently. Either way, it ships.\n"
        '2026-01-12 09:40,Beacon LLC,"Properly, quoted body stays whole too."\n'
    )
    src = _write(tmp_path, "in.csv", csv)
    out = tmp_path / "corpus"
    ingest_generic.ingest(src, out, primary="Beacon LLC")

    jan12 = _read_messages(out, "2026-01-12")
    bodies = {m["body"] for m in jan12["messages"]}
    assert "We read it differently. Either way, it ships." in bodies
    assert "Properly, quoted body stays whole too." in bodies


def test_csv_skips_blank_and_bodyless_rows(tmp_path):
    """Rows with an empty body or that are entirely blank are skipped."""
    csv = (
        "timestamp,sender,body\n"
        "2026-01-12 09:14,Acme Corp,Real message.\n"
        "2026-01-12 09:20,Acme Corp,\n"          # empty body -> skipped
        "\n"                                      # blank row -> skipped
        "2026-01-12 09:40,Beacon LLC,Another real one.\n"
    )
    src = _write(tmp_path, "in.csv", csv)
    out = tmp_path / "corpus"
    stats = ingest_generic.ingest(src, out, primary="Beacon LLC")

    jan12 = _read_messages(out, "2026-01-12")
    assert len(jan12["messages"]) == 2
    assert stats["total_messages"] == 2


def test_idx_is_per_date_zero_based(tmp_path):
    """idx resets to 0 at the start of each date."""
    src = _write(tmp_path, "in.csv", CSV_CANONICAL)
    out = tmp_path / "corpus"
    ingest_generic.ingest(src, out, primary="Beacon LLC")

    for date in ("2026-01-12", "2026-01-20", "2026-02-02"):
        msgs = _read_messages(out, date)["messages"]
        assert [m["idx"] for m in msgs] == list(range(len(msgs)))


# ── Integration check against the committed sample ──────────────────────────

def test_integration_sample_correspondence(tmp_path):
    """Extra check: the real committed fictional sample ingests cleanly.

    Skips if the sample file is not present (it is committed at
    examples/raw/sample-correspondence.csv).
    """
    sample = (
        Path(__file__).resolve().parents[1]
        / "examples" / "raw" / "sample-correspondence.csv"
    )
    if not sample.exists():
        pytest.skip("sample-correspondence.csv not present")

    out = tmp_path / "sample-corpus"
    stats = ingest_generic.ingest(sample, out, primary="Atlas Web Services")

    assert stats["total_messages"] == 41
    assert stats["format"] == "csv"
    # Atlas is the primary -> "to"; Northwind is the counterparty -> "from".
    assert stats["senders"]["Atlas Web Services"] == "to"
    assert stats["senders"]["Northwind Trading"] == "from"
    # First date in the sample.
    jan12 = _read_messages(out, "2026-01-12")
    assert len(jan12["messages"]) == 3
    assert jan12["messages"][0]["direction"] == "to"  # Atlas opens
