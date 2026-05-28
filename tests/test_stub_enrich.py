# -*- coding: utf-8 -*-
"""Tests for pipeline/enrich/stub_enrich.py — the offline heuristic enricher.

Because the stub enricher is fully deterministic (no randomness, no LLM, no
clock-dependent logic except the `_enrichment.enriched_at` timestamp), these
tests assert exact output for known inputs.

Test corpus I/O is confined to pytest `tmp_path` — the real `corpus/` is never
touched.
"""
import importlib.util
import json
import sys
from pathlib import Path

import pytest

# ── Import the module under test by path ──────────────────────────────────
# Same pattern the pipeline scripts use: put the module's package dir
# (pipeline/) on sys.path so its `from _config import ...` resolves, then load
# the file directly so the test does not depend on cwd.
_REPO_ROOT = Path(__file__).resolve().parents[1]
_ENRICH_DIR = _REPO_ROOT / "pipeline" / "enrich"
sys.path.insert(0, str(_REPO_ROOT / "pipeline"))

_spec = importlib.util.spec_from_file_location(
    "stub_enrich", _ENRICH_DIR / "stub_enrich.py"
)
stub_enrich = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(stub_enrich)


# ── Fixtures ───────────────────────────────────────────────────────────────
def _msg(idx, direction, body, time="09:00", type="text"):
    """Build one message dict in the messages.json schema."""
    return {"idx": idx, "time": time, "direction": direction,
            "type": type, "body": body}


def _write_date(corpus_dir, date, messages):
    """Write a corpus/<date>/messages.json file and return its folder."""
    folder = corpus_dir / date
    folder.mkdir(parents=True, exist_ok=True)
    payload = {"date": date, "messages": messages}
    (folder / "messages.json").write_text(
        json.dumps(payload), encoding="utf-8")
    return folder


# ===========================================================================
# enrich_date() — top-level shape and schema
# ===========================================================================
def test_enrich_date_returns_minimal_schema():
    """enrich_date produces exactly the pass1/pass3/pass4/_enrichment subset."""
    events = stub_enrich.enrich_date([
        _msg(0, "from", "Please send the invoice today."),
        _msg(1, "to", "Sure, sending it now."),
    ])

    # Top-level keys
    assert set(events.keys()) == {"pass1", "pass3", "pass4", "_enrichment"}

    # pass1
    assert "speech_acts" in events["pass1"]
    # pass3
    assert set(events["pass3"].keys()) == {
        "valence", "escalations", "repair_sequences"}
    # pass4
    assert set(events["pass4"].keys()) == {"topic_thread", "demand_withdraw"}

    # _enrichment metadata
    enr = events["_enrichment"]
    assert enr["backend"] == "stub"
    assert isinstance(enr["enriched_at"], str)
    assert enr["enriched_at"]  # non-empty ISO-8601 string


def test_enrich_date_speaker_keys_are_party_roles_never_names():
    """Every speaker field is 'party_a' or 'party_b' — never a real name."""
    events = stub_enrich.enrich_date([
        _msg(0, "from", "You never reply to me."),
        _msg(1, "to", "I am sorry about that."),
    ])
    speakers = set()
    for sa in events["pass1"]["speech_acts"]:
        speakers.add(sa["speaker"])
    for v in events["pass3"]["valence"]:
        speakers.add(v["speaker"])
    assert speakers <= {"party_a", "party_b"}
    # direction 'from' -> party_a, 'to' -> party_b
    assert events["pass1"]["speech_acts"][0]["speaker"] == "party_a"
    assert events["pass1"]["speech_acts"][1]["speaker"] == "party_b"


def test_enrich_date_empty_message_list():
    """An empty date yields empty arrays but a well-formed schema."""
    events = stub_enrich.enrich_date([])
    assert events["pass1"]["speech_acts"] == []
    assert events["pass3"]["valence"] == []
    assert events["pass3"]["escalations"] == []
    assert events["pass3"]["repair_sequences"] == []
    assert events["pass4"]["topic_thread"] == []
    assert events["pass4"]["demand_withdraw"] == []
    assert events["_enrichment"]["backend"] == "stub"


def test_enrich_date_is_deterministic():
    """Same input -> identical output (modulo the timestamp)."""
    msgs = [
        _msg(0, "from", "Please fix this now, this is unacceptable."),
        _msg(1, "to", "I hear you, sorry, let's sort it out."),
    ]
    a = stub_enrich.enrich_date(msgs)
    b = stub_enrich.enrich_date(msgs)
    a["_enrichment"].pop("enriched_at")
    b["_enrichment"].pop("enriched_at")
    assert a == b


# ===========================================================================
# Valence heuristic — integer -2..+2 from positive/negative cue words
# ===========================================================================
def test_valence_negative_cue_word():
    events = stub_enrich.enrich_date([_msg(0, "from", "This is terrible.")])
    v = events["pass3"]["valence"][0]
    assert v == {"msg_index": 0, "speaker": "party_a", "valence": -1}


def test_valence_positive_cue_word():
    events = stub_enrich.enrich_date([_msg(0, "to", "Thank you, this is great.")])
    v = events["pass3"]["valence"][0]
    assert v["valence"] == 2  # two positive cues -> clamped/strong positive
    assert v["speaker"] == "party_b"


def test_valence_neutral_when_no_cues():
    events = stub_enrich.enrich_date([_msg(0, "from", "The meeting is at noon.")])
    assert events["pass3"]["valence"][0]["valence"] == 0


def test_valence_clamped_to_range():
    """Many negative cues still clamp to -2; many positive to +2."""
    neg = stub_enrich.enrich_date([
        _msg(0, "from", "terrible awful horrible disgusting hate angry")])
    assert neg["pass3"]["valence"][0]["valence"] == -2

    pos = stub_enrich.enrich_date([
        _msg(0, "to", "great wonderful thank you love appreciate happy")])
    assert pos["pass3"]["valence"][0]["valence"] == 2

    for events in (neg, pos):
        for item in events["pass3"]["valence"]:
            assert -2 <= item["valence"] <= 2


def test_valence_mixed_cues_net_out():
    """A message with one positive and one negative cue nets to neutral."""
    events = stub_enrich.enrich_date([
        _msg(0, "from", "Thanks, but this is still wrong.")])
    assert events["pass3"]["valence"][0]["valence"] == 0


# ===========================================================================
# Speech-act heuristic — act_type from punctuation / keywords
# ===========================================================================
def test_act_type_question_is_directive():
    """A '?' produces a directive act (rogative/question)."""
    events = stub_enrich.enrich_date([_msg(0, "from", "Can you send it?")])
    assert events["pass1"]["speech_acts"][0]["act_type"] == "directive"


def test_act_type_commissive_from_promise_keyword():
    events = stub_enrich.enrich_date([_msg(0, "to", "I will send it tomorrow.")])
    assert events["pass1"]["speech_acts"][0]["act_type"] == "commissive"


def test_act_type_expressive_from_feeling_keyword():
    events = stub_enrich.enrich_date([_msg(0, "from", "I feel hurt by this.")])
    assert events["pass1"]["speech_acts"][0]["act_type"] == "expressive"


def test_act_type_default_is_assertive():
    """A plain declarative statement defaults to assertive."""
    events = stub_enrich.enrich_date([_msg(0, "to", "The report is finished.")])
    assert events["pass1"]["speech_acts"][0]["act_type"] == "assertive"


def test_act_type_values_are_in_allowed_set():
    allowed = {"assertive", "directive", "commissive",
               "expressive", "declarative"}
    events = stub_enrich.enrich_date([
        _msg(0, "from", "Can you do this?"),
        _msg(1, "to", "I promise I will."),
        _msg(2, "from", "I feel ignored."),
        _msg(3, "to", "The file is attached."),
    ])
    for sa in events["pass1"]["speech_acts"]:
        assert sa["act_type"] in allowed


# ===========================================================================
# Topic heuristic — keyword buckets, stable thread ids
# ===========================================================================
def test_topic_keyword_bucket():
    """An invoice/payment keyword lands a message in the billing topic."""
    events = stub_enrich.enrich_date([
        _msg(0, "from", "The invoice is overdue and the payment is missing.")])
    t = events["pass4"]["topic_thread"][0]
    assert t["msg_index"] == 0
    assert t["topic"] == "billing"
    assert t["thread_id"]  # non-empty stable id


def test_topic_same_bucket_shares_thread_id():
    """Two messages in the same topic bucket share one thread_id."""
    events = stub_enrich.enrich_date([
        _msg(0, "from", "Let's set a time to meet about the schedule."),
        _msg(1, "to", "The invoice payment is the other issue."),
        _msg(2, "from", "Back to the meeting schedule please."),
    ])
    threads = {t["msg_index"]: t for t in events["pass4"]["topic_thread"]}
    # msg 0 and msg 2 are both scheduling
    assert threads[0]["topic"] == "scheduling"
    assert threads[2]["topic"] == "scheduling"
    assert threads[0]["thread_id"] == threads[2]["thread_id"]
    # msg 1 is billing -> different thread
    assert threads[1]["topic"] == "billing"
    assert threads[1]["thread_id"] != threads[0]["thread_id"]


def test_topic_general_bucket_when_no_keyword():
    events = stub_enrich.enrich_date([_msg(0, "from", "Okay sounds fine.")])
    assert events["pass4"]["topic_thread"][0]["topic"] == "general"


# ===========================================================================
# Escalation heuristic — runs of negative valence
# ===========================================================================
def test_escalation_detected_from_negative_run():
    """3+ consecutive negative-valence messages form one escalation span."""
    events = stub_enrich.enrich_date([
        _msg(0, "to", "Good morning."),
        _msg(1, "from", "This is terrible."),
        _msg(2, "to", "That is awful and wrong."),
        _msg(3, "from", "I hate this whole mess."),
        _msg(4, "to", "Anyway, lunch is at noon."),
    ])
    esc = events["pass3"]["escalations"]
    assert len(esc) == 1
    assert esc[0]["start_index"] == 1
    assert esc[0]["end_index"] == 3
    assert esc[0]["severity"] in {"low", "medium", "high"}


def test_escalation_not_detected_for_short_run():
    """A single negative message is not an escalation (run < 3)."""
    events = stub_enrich.enrich_date([
        _msg(0, "to", "Good morning."),
        _msg(1, "from", "This is terrible."),
        _msg(2, "to", "Anyway, lunch is at noon."),
    ])
    assert events["pass3"]["escalations"] == []


def test_escalation_severity_scales_with_intensity():
    """A run of strongly-negative (-2) messages is more severe than mild."""
    mild = stub_enrich.enrich_date([
        _msg(0, "from", "This is wrong."),
        _msg(1, "to", "That is wrong too."),
        _msg(2, "from", "Still wrong."),
    ])
    severe = stub_enrich.enrich_date([
        _msg(0, "from", "I hate this awful terrible disgusting mess."),
        _msg(1, "to", "Awful horrible disgusting hateful nonsense."),
        _msg(2, "from", "Disgusting awful terrible hateful garbage."),
    ])
    mild_sev = mild["pass3"]["escalations"][0]["severity"]
    severe_sev = severe["pass3"]["escalations"][0]["severity"]
    rank = {"low": 0, "medium": 1, "high": 2}
    assert rank[severe_sev] > rank[mild_sev]


# ===========================================================================
# Repair heuristic — apology / "sorry" / "let's" cues
# ===========================================================================
def test_repair_detected_from_apology():
    events = stub_enrich.enrich_date([
        _msg(0, "from", "You are always late."),
        _msg(1, "to", "I am sorry, that was my fault."),
    ])
    rep = events["pass3"]["repair_sequences"]
    assert len(rep) == 1
    assert rep[0] == {"msg_index": 1, "type": "apology"}


def test_repair_detected_from_lets_cue():
    """A "let's" collaborative bid is coded as a repair of type 'bid'."""
    events = stub_enrich.enrich_date([
        _msg(0, "from", "This is going badly."),
        _msg(1, "to", "Let's start over and figure this out."),
    ])
    rep = events["pass3"]["repair_sequences"]
    assert {"msg_index": 1, "type": "bid"} in rep


def test_repair_absent_when_no_cue():
    events = stub_enrich.enrich_date([
        _msg(0, "from", "The invoice is attached."),
        _msg(1, "to", "Received, thanks."),
    ])
    assert events["pass3"]["repair_sequences"] == []


def test_repair_apology_takes_precedence_over_bid():
    """A message with both 'sorry' and 'let's' is coded once, as apology."""
    events = stub_enrich.enrich_date([
        _msg(0, "from", "You missed the deadline."),
        _msg(1, "to", "Sorry — let's fix it together."),
    ])
    rep = events["pass3"]["repair_sequences"]
    assert len(rep) == 1
    assert rep[0]["type"] == "apology"


# ===========================================================================
# Demand-withdraw heuristic — directive followed by withdrawal/silence
# ===========================================================================
def test_demand_withdraw_detected():
    """A directive demand answered by a withdrawing reply is flagged."""
    events = stub_enrich.enrich_date([
        _msg(0, "from", "You need to answer me right now!"),
        _msg(1, "to", "Whatever. I do not want to talk about this."),
    ])
    dw = events["pass4"]["demand_withdraw"]
    assert len(dw) == 1
    assert dw[0]["start_index"] == 0
    assert dw[0]["pattern"] == "demand_withdraw"


def test_demand_withdraw_absent_for_cooperative_reply():
    events = stub_enrich.enrich_date([
        _msg(0, "from", "Can you please send the file?"),
        _msg(1, "to", "Of course, sending it now."),
    ])
    assert events["pass4"]["demand_withdraw"] == []


# ===========================================================================
# enrich_corpus() — directory walk, file output, idempotency
# ===========================================================================
def test_enrich_corpus_writes_events_files(tmp_path):
    """enrich_corpus writes one events.json per date folder."""
    _write_date(tmp_path, "2026-01-12", [
        _msg(0, "from", "Please send the invoice."),
        _msg(1, "to", "Sending it now, thanks."),
    ])
    _write_date(tmp_path, "2026-01-13", [
        _msg(0, "to", "Good morning."),
    ])

    stats = stub_enrich.enrich_corpus(tmp_path)

    e1 = tmp_path / "2026-01-12" / "events.json"
    e2 = tmp_path / "2026-01-13" / "events.json"
    assert e1.exists() and e2.exists()

    data = json.loads(e1.read_text(encoding="utf-8"))
    assert set(data.keys()) == {"pass1", "pass3", "pass4", "_enrichment"}
    assert data["_enrichment"]["backend"] == "stub"
    assert len(data["pass1"]["speech_acts"]) == 2

    # stats report what happened
    assert stats["dates_enriched"] == 2


def test_enrich_corpus_handles_bare_list_messages_json(tmp_path):
    """messages.json may be a bare list instead of {"messages": [...]}."""
    folder = tmp_path / "2026-02-01"
    folder.mkdir(parents=True)
    (folder / "messages.json").write_text(
        json.dumps([_msg(0, "from", "Hello there.")]), encoding="utf-8")

    stats = stub_enrich.enrich_corpus(tmp_path)
    assert stats["dates_enriched"] == 1
    data = json.loads((folder / "events.json").read_text(encoding="utf-8"))
    assert len(data["pass1"]["speech_acts"]) == 1


def test_enrich_corpus_skips_non_date_folders(tmp_path):
    """Folders that are not YYYY-MM-DD (e.g. _progress) are ignored."""
    _write_date(tmp_path, "2026-03-01", [_msg(0, "from", "Hi.")])
    junk = tmp_path / "_scratch"
    junk.mkdir()
    (junk / "messages.json").write_text("{}", encoding="utf-8")

    stats = stub_enrich.enrich_corpus(tmp_path)
    assert stats["dates_enriched"] == 1
    assert not (junk / "events.json").exists()


def test_enrich_corpus_preserves_existing_event_keys(tmp_path):
    """An existing events.json (e.g. pass2 from a real run) is not clobbered;
    the stub adds its keys alongside."""
    folder = _write_date(tmp_path, "2026-04-01", [_msg(0, "from", "Hello.")])
    (folder / "events.json").write_text(
        json.dumps({"pass2": {"note": "real-llm-output"}}), encoding="utf-8")

    stub_enrich.enrich_corpus(tmp_path)

    data = json.loads((folder / "events.json").read_text(encoding="utf-8"))
    # Pre-existing key survives
    assert data["pass2"] == {"note": "real-llm-output"}
    # Stub keys added
    assert "pass1" in data and "pass3" in data and "pass4" in data


def test_enrich_corpus_is_idempotent(tmp_path):
    """Running twice yields the same events.json content (modulo timestamp)."""
    _write_date(tmp_path, "2026-05-01", [
        _msg(0, "from", "This is terrible and wrong."),
        _msg(1, "to", "I am sorry, let's fix it."),
    ])
    stub_enrich.enrich_corpus(tmp_path)
    first = json.loads(
        (tmp_path / "2026-05-01" / "events.json").read_text(encoding="utf-8"))
    stub_enrich.enrich_corpus(tmp_path)
    second = json.loads(
        (tmp_path / "2026-05-01" / "events.json").read_text(encoding="utf-8"))

    first["_enrichment"].pop("enriched_at")
    second["_enrichment"].pop("enriched_at")
    assert first == second


def test_enrich_corpus_empty_dir_returns_zero(tmp_path):
    """An empty corpus directory enriches nothing without error."""
    stats = stub_enrich.enrich_corpus(tmp_path)
    assert stats["dates_enriched"] == 0


def test_enrich_corpus_missing_dir_raises(tmp_path):
    """A nonexistent corpus directory is a clear error."""
    with pytest.raises((FileNotFoundError, NotADirectoryError)):
        stub_enrich.enrich_corpus(tmp_path / "does-not-exist")
