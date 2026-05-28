# -*- coding: utf-8 -*-
"""Tests for ``pipeline/sqlite_sync.py`` — additive SQLite materialization.

These exercise the round-trip contract:

    JSON corpus  ->  sync_matter()  ->  _index.sqlite  ->  read it back

and assert that the rows reflect the source JSON. They run against a
purpose-built temp corpus so the assertions stay decoupled from the
committed sample's exact counts (which can shift if the sample is
re-enriched).
"""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pytest

# pipeline/ is a sys.path entry in every other test file; do the same here.
_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO / "pipeline"))

from sqlite_sync import (  # noqa: E402
    INDEX_FILENAME,
    SqliteSyncError,
    sync_matter,
)


# ── Fixtures ────────────────────────────────────────────────────────────────
def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


@pytest.fixture()
def tiny_matter(tmp_path: Path) -> Path:
    """Build a minimal two-date matter under tmp_path/matter."""
    matter = tmp_path / "matter"
    organized = matter / "organized"

    _write_json(
        organized / "2026-02-01" / "messages.json",
        {
            "date": "2026-02-01",
            "messages": [
                {"idx": 0, "time": "09:00", "direction": "to", "type": "text",
                 "body": "Good morning."},
                {"idx": 1, "time": "09:05", "direction": "from", "type": "text",
                 "body": "Morning! Are we on for Friday?"},
            ],
        },
    )
    _write_json(
        organized / "2026-02-01" / "events.json",
        {
            "pass3": {
                "valence": [
                    {"msg_index": 0, "speaker": "party_b", "valence": 1},
                    {"msg_index": 1, "speaker": "party_a", "valence": 0},
                ],
                "escalations": [],
                "repair_sequences": [],
            },
            "pass4": {
                "topic_thread": [
                    {"msg_index": 0, "topic": "logistics", "thread_id": 1},
                    {"msg_index": 1, "topic": "logistics", "thread_id": 1},
                ],
                "demand_withdraw": [],
            },
        },
    )

    _write_json(
        organized / "2026-02-02" / "messages.json",
        {
            "date": "2026-02-02",
            "messages": [
                {"idx": 0, "time": "10:00", "direction": "from", "type": "text",
                 "body": "You never reply on time!"},
                {"idx": 1, "time": "10:01", "direction": "to", "type": "text",
                 "body": "I always do my best."},
            ],
        },
    )
    _write_json(
        organized / "2026-02-02" / "events.json",
        {
            "pass3": {
                "valence": [
                    {"msg_index": 0, "speaker": "party_a", "valence": -2},
                    {"msg_index": 1, "speaker": "party_b", "valence": -1},
                ],
                "escalations": [
                    {"start_index": 0, "end_index": 1, "length": 2,
                     "speakers": ["party_a", "party_b"], "peak_valence": -2},
                ],
                "repairs": [],
            },
            "pass4": {
                "topic_thread": [
                    {"msg_index": 0, "topic": "conflict", "thread_id": 1},
                    {"msg_index": 1, "topic": "conflict", "thread_id": 1},
                ],
                "demand_withdraw": [
                    {"stimulus_index": 0, "stimulus_speaker": "party_a",
                     "pattern": "demand",
                     "response_index": 1, "response_speaker": "party_b",
                     "counter_pattern": "withdraw"},
                ],
            },
        },
    )

    return matter


# ── Tests ───────────────────────────────────────────────────────────────────
def test_sync_creates_index_file(tiny_matter: Path) -> None:
    stats = sync_matter(tiny_matter)
    db_path = tiny_matter / "organized" / INDEX_FILENAME
    assert db_path.is_file()
    assert stats["index_path"].endswith(INDEX_FILENAME)
    assert stats["dates"] == 2


def test_messages_round_trip(tiny_matter: Path) -> None:
    sync_matter(tiny_matter)
    db = sqlite3.connect(str(tiny_matter / "organized" / INDEX_FILENAME))
    try:
        cur = db.execute("SELECT date, idx, sender, from_party, to_party, "
                         "topic, valence FROM messages ORDER BY date, idx")
        rows = cur.fetchall()
    finally:
        db.close()
    # Two dates × two messages = four rows.
    assert len(rows) == 4

    # First message — direction 'to' → party_b sender; from_party=party_b.
    assert rows[0] == ("2026-02-01", 0, "party_b", "party_b", "party_a",
                       "logistics", 1.0)
    # Second message — direction 'from' → party_a sender.
    assert rows[1][2] == "party_a"
    assert rows[1][3] == "party_a"
    assert rows[1][4] == "party_b"
    # Conflict day — peak negative valence.
    assert rows[2] == ("2026-02-02", 0, "party_a", "party_a", "party_b",
                       "conflict", -2.0)


def test_events_round_trip(tiny_matter: Path) -> None:
    sync_matter(tiny_matter)
    db = sqlite3.connect(str(tiny_matter / "organized" / INDEX_FILENAME))
    try:
        cur = db.execute("SELECT date, type, evidence_msg_id FROM events "
                         "ORDER BY date, type")
        rows = cur.fetchall()
    finally:
        db.close()
    # One escalation + one demand_withdraw on 2026-02-02.
    types = sorted(r[1] for r in rows)
    assert types == ["demand_withdraw", "escalation"]
    # Evidence id encodes "<date>:<msg_index>".
    for row in rows:
        assert row[0] == "2026-02-02"
        assert row[2] == "2026-02-02:0"


def test_sync_is_idempotent(tiny_matter: Path) -> None:
    """Running the sync twice should not duplicate rows."""
    sync_matter(tiny_matter)
    first = sync_matter(tiny_matter)
    second = sync_matter(tiny_matter)
    assert first["messages"] == second["messages"]
    assert first["events"] == second["events"]

    db = sqlite3.connect(str(tiny_matter / "organized" / INDEX_FILENAME))
    try:
        count = db.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
    finally:
        db.close()
    assert count == 4


def test_indexes_exist(tiny_matter: Path) -> None:
    """The indexed columns must actually be indexed (perf contract)."""
    sync_matter(tiny_matter)
    db = sqlite3.connect(str(tiny_matter / "organized" / INDEX_FILENAME))
    try:
        names = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='index'")}
    finally:
        db.close()
    assert "idx_messages_date" in names
    assert "idx_messages_sender" in names
    assert "idx_messages_topic" in names
    assert "idx_events_date" in names
    assert "idx_events_type" in names


def test_handles_missing_events_json(tmp_path: Path) -> None:
    """Dates with messages but no events.json should still load messages."""
    matter = tmp_path / "matter"
    _write_json(
        matter / "organized" / "2026-03-01" / "messages.json",
        {
            "date": "2026-03-01",
            "messages": [
                {"idx": 0, "time": "09:00", "direction": "to", "type": "text",
                 "body": "Hello."},
            ],
        },
    )
    sync_matter(matter)
    db = sqlite3.connect(str(matter / "organized" / INDEX_FILENAME))
    try:
        rows = db.execute("SELECT date, idx, topic, valence FROM messages").fetchall()
    finally:
        db.close()
    assert rows == [("2026-03-01", 0, None, None)]


def test_accepts_organized_dir_directly(tmp_path: Path) -> None:
    """If the caller passes the organized/ root, sync should still find dates."""
    organized = tmp_path / "organized"
    _write_json(
        organized / "2026-04-01" / "messages.json",
        {
            "date": "2026-04-01",
            "messages": [
                {"idx": 0, "time": "11:00", "direction": "from",
                 "type": "text", "body": "test"},
            ],
        },
    )
    stats = sync_matter(organized)
    assert stats["messages"] == 1
    assert (organized / INDEX_FILENAME).is_file()


def test_missing_matter_dir_raises(tmp_path: Path) -> None:
    with pytest.raises(SqliteSyncError):
        sync_matter(tmp_path / "does-not-exist")


def test_empty_matter_dir_raises(tmp_path: Path) -> None:
    empty = tmp_path / "empty-matter"
    empty.mkdir()
    with pytest.raises(SqliteSyncError):
        sync_matter(empty)
