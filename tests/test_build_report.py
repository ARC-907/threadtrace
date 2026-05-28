# -*- coding: utf-8 -*-
"""Tests for Module 3 — pipeline/report/build_report.py.

Covers: the timeline section, the issue summary, the sentiment chart file
being produced, and graceful handling of a date with no events.json. All
corpus I/O is confined to pytest's tmp_path — the real corpus/ is never touched.
"""
import json
import sys
from pathlib import Path

import pytest

# Import the module under test by inserting its directory on sys.path —
# the same pattern the pipeline scripts use for _config.
_REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO_ROOT / "pipeline" / "report"))

import build_report  # noqa: E402


# ── Fixtures ────────────────────────────────────────────────────────────────

def _write_date(corpus_dir, date, messages, events=None):
    """Create <corpus_dir>/<date>/ with messages.json (+ optional events.json)."""
    day = corpus_dir / date
    day.mkdir(parents=True, exist_ok=True)
    (day / "messages.json").write_text(
        json.dumps({"date": date, "messages": messages}), encoding="utf-8"
    )
    if events is not None:
        (day / "events.json").write_text(json.dumps(events), encoding="utf-8")
    return day


def _messages(n_from=1, n_to=1):
    """Build a simple alternating message list."""
    msgs = []
    idx = 0
    for _ in range(max(n_from, n_to)):
        if n_from > 0:
            msgs.append({"idx": idx, "time": "09:14", "direction": "from",
                         "type": "text", "body": "inbound message"})
            idx += 1
            n_from -= 1
        if n_to > 0:
            msgs.append({"idx": idx, "time": "09:31", "direction": "to",
                         "type": "text", "body": "outbound message"})
            idx += 1
            n_to -= 1
    return msgs


def _events(valences, topics=("invoice dispute",), escalations=0, repairs=0):
    """Build a minimal events.json subset (pass1/pass3/pass4 + _enrichment)."""
    valence_objs = [
        {"msg_index": i, "speaker": "party_a" if i % 2 == 0 else "party_b",
         "valence": v}
        for i, v in enumerate(valences)
    ]
    esc_objs = [
        {"start_index": 0, "end_index": 2, "severity": "medium"}
        for _ in range(escalations)
    ]
    repair_objs = [
        {"msg_index": 1, "type": "apology"} for _ in range(repairs)
    ]
    topic_objs = [
        {"msg_index": i, "topic": t, "thread_id": f"t{i}"}
        for i, t in enumerate(topics)
    ]
    return {
        "pass1": {
            "speech_acts": [
                {"msg_index": 0, "speaker": "party_a", "act_type": "directive"}
            ]
        },
        "pass3": {
            "valence": valence_objs,
            "escalations": esc_objs,
            "repair_sequences": repair_objs,
        },
        "pass4": {
            "topic_thread": topic_objs,
            "demand_withdraw": [],
        },
        "_enrichment": {"backend": "stub", "enriched_at": "2026-01-12T00:00:00"},
    }


@pytest.fixture
def corpus(tmp_path):
    """A two-date enriched corpus with distinct topics and valences."""
    corpus_dir = tmp_path / "organized"
    _write_date(corpus_dir, "2026-01-12", _messages(2, 2),
                _events([-1, -2, -1, 0], topics=("invoice dispute",
                                                  "invoice dispute"),
                        escalations=1, repairs=0))
    _write_date(corpus_dir, "2026-01-15", _messages(1, 2),
                _events([1, 2, 1], topics=("delivery schedule",),
                        escalations=0, repairs=1))
    return corpus_dir


def _table_row(text, needle):
    """Return the first Markdown *table* row containing ``needle``.

    A date string also appears in the report header (e.g. the date-range
    line), so plain substring matching is ambiguous. Table rows start with
    a pipe; this restricts the match to the timeline / issue tables.
    """
    rows = [ln for ln in text.splitlines()
            if ln.lstrip().startswith("|") and needle in ln]
    assert rows, f"expected a table row containing {needle!r}"
    return rows[0]


# ── Happy path: report + chart get produced ─────────────────────────────────

def test_build_report_returns_report_path(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    result = build_report.build_report(corpus, out_dir)
    assert isinstance(result, Path)
    assert result.exists()
    assert result.name == "report.md"


def test_sentiment_chart_png_is_produced(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    build_report.build_report(corpus, out_dir)
    chart = out_dir / "sentiment.png"
    assert chart.exists(), "sentiment.png should be written next to report.md"
    assert chart.stat().st_size > 0, "chart file should not be empty"
    # PNG magic number — confirm it is a real image.
    assert chart.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"


def test_report_references_the_chart(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus, out_dir)
    text = report.read_text(encoding="utf-8")
    assert "sentiment.png" in text, "Markdown must reference the chart image"


# ── Timeline section ────────────────────────────────────────────────────────

def test_timeline_lists_every_date(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus, out_dir)
    text = report.read_text(encoding="utf-8")
    assert "Timeline" in text
    assert "2026-01-12" in text
    assert "2026-01-15" in text


def test_timeline_reports_message_counts(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus, out_dir)
    text = report.read_text(encoding="utf-8")
    # 2026-01-12 has 4 messages, 2026-01-15 has 3.
    row = _table_row(text, "2026-01-12")
    assert "| 4 |" in row, "row for 2026-01-12 should show its 4-message count"


def test_timeline_reports_mean_valence(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus, out_dir)
    text = report.read_text(encoding="utf-8")
    # 2026-01-12 valences [-1,-2,-1,0] -> mean -1.0; should appear negative.
    row = _table_row(text, "2026-01-12")
    assert "-1.0" in row or "-1.00" in row


def test_timeline_reports_escalation_and_repair_counts(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus, out_dir)
    text = report.read_text(encoding="utf-8")
    row_12 = _table_row(text, "2026-01-12")
    row_15 = _table_row(text, "2026-01-15")
    # 01-12 has 1 escalation / 0 repairs; 01-15 has 0 escalations / 1 repair.
    assert "1" in row_12
    assert "1" in row_15


# ── Issue summary ───────────────────────────────────────────────────────────

def test_issue_summary_aggregates_topics(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus, out_dir)
    text = report.read_text(encoding="utf-8")
    assert "Issue Summary" in text
    assert "invoice dispute" in text
    assert "delivery schedule" in text


def test_issue_summary_counts_topic_frequency(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus, out_dir)
    text = report.read_text(encoding="utf-8")
    # "invoice dispute" appears twice on 01-12; "delivery schedule" once.
    issue_lines = [ln for ln in text.splitlines() if "invoice dispute" in ln]
    assert issue_lines, "issue summary should have an 'invoice dispute' row"
    assert "2" in issue_lines[0], "invoice dispute frequency should be 2"


# ── Edge case: a date with no events.json (un-enriched) ─────────────────────

def test_unenriched_date_is_marked_not_enriched(tmp_path):
    corpus_dir = tmp_path / "organized"
    # One enriched date, one with messages but NO events.json.
    _write_date(corpus_dir, "2026-02-01", _messages(1, 1),
                _events([0, 1]))
    _write_date(corpus_dir, "2026-02-05", _messages(2, 1), events=None)

    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus_dir, out_dir)
    text = report.read_text(encoding="utf-8")

    assert "2026-02-05" in text, "un-enriched date must still appear in timeline"
    row = _table_row(text, "2026-02-05")
    assert "not enriched" in row.lower(), \
        "the un-enriched date row should say 'not enriched'"


def test_unenriched_date_does_not_crash_chart(tmp_path):
    """A corpus where a date has no enrichment must still yield a valid PNG."""
    corpus_dir = tmp_path / "organized"
    _write_date(corpus_dir, "2026-02-01", _messages(1, 1), _events([0, 1]))
    _write_date(corpus_dir, "2026-02-05", _messages(2, 1), events=None)

    out_dir = tmp_path / "reports"
    build_report.build_report(corpus_dir, out_dir)
    chart = out_dir / "sentiment.png"
    assert chart.exists()
    assert chart.read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"


# ── Defensive reading: tolerate the richer real-pass shape & missing keys ────

def test_handles_events_json_with_missing_pass_keys(tmp_path):
    """events.json with only _enrichment (no pass1/3/4) must not crash."""
    corpus_dir = tmp_path / "organized"
    day = _write_date(corpus_dir, "2026-03-01", _messages(1, 1), events={})
    (day / "events.json").write_text(
        json.dumps({"_enrichment": {"backend": "stub"}}), encoding="utf-8"
    )
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus_dir, out_dir)
    text = report.read_text(encoding="utf-8")
    assert "2026-03-01" in text


def test_handles_messages_as_bare_list(tmp_path):
    """messages.json may be a bare list rather than {'messages': [...]}."""
    corpus_dir = tmp_path / "organized"
    day = corpus_dir / "2026-04-01"
    day.mkdir(parents=True)
    (day / "messages.json").write_text(
        json.dumps(_messages(2, 1)), encoding="utf-8"
    )
    (day / "events.json").write_text(
        json.dumps(_events([1, 0, -1])), encoding="utf-8"
    )
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus_dir, out_dir)
    row = _table_row(report.read_text(encoding="utf-8"), "2026-04-01")
    assert "| 3 |" in row, "bare-list messages.json should still count 3 messages"


# ── Output schema ───────────────────────────────────────────────────────────

def test_report_has_all_three_sections(corpus, tmp_path):
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus, out_dir)
    text = report.read_text(encoding="utf-8")
    assert "Timeline" in text
    assert "Issue Summary" in text
    assert "Sentiment" in text


def test_empty_corpus_does_not_crash(tmp_path):
    """A corpus directory with no dated folders should still produce a report."""
    corpus_dir = tmp_path / "organized"
    corpus_dir.mkdir()
    out_dir = tmp_path / "reports"
    report = build_report.build_report(corpus_dir, out_dir)
    assert report.exists()
