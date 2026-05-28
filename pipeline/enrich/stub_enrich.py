# -*- coding: utf-8 -*-
"""Stub enrichment — offline, deterministic, heuristic.

This module runs the ThreadTrace *enrichment* stage with **no LLM**. It exists
so the whole pipeline (ingest -> enrich -> extract -> report) can run
end-to-end offline, for **testing and demos**.

NOT ANALYSIS-GRADE. The behavioral coding here is produced by crude word-list
and punctuation heuristics — not a model trained on discourse. It is wrong
often and by design. Do **not** present its output as a real assessment of a
correspondence. The genuine enrichment is `pipeline/enrich/passN_*.py`, which
sends each date to an LLM with a behavioral-coding prompt. Select the stub via
the config value `llm.backend = "stub"`.

What it does
------------
For every date folder in the corpus it reads ``messages.json`` and writes
``events.json`` containing the **minimal report-relevant subset** of the
enrichment schema (see ``docs/architecture.md``):

    {
      "pass1": {"speech_acts": [{"msg_index", "speaker", "act_type"}]},
      "pass3": {
        "valence":          [{"msg_index", "speaker", "valence"}],
        "escalations":      [{"start_index", "end_index", "severity"}],
        "repair_sequences": [{"msg_index", "type"}]
      },
      "pass4": {
        "topic_thread":    [{"msg_index", "topic", "thread_id"}],
        "demand_withdraw": [{"start_index", "pattern"}]
      },
      "_enrichment": {"backend": "stub", "enriched_at": "<iso8601>"}
    }

The real passes write much richer data under the same ``pass1``..``pass4``
keys; downstream consumers (``build_report.py``) read defensively so they work
with either.

Determinism
-----------
Every heuristic is a pure function of message text. There is no randomness and
no clock-dependent branching. The only non-deterministic field is
``_enrichment.enriched_at`` (a wall-clock ISO-8601 stamp). Drop that field and
the output is byte-for-byte reproducible — which is what the test suite relies
on.

CLI
---
    python pipeline/enrich/stub_enrich.py [--corpus <dir>]

``--corpus`` defaults to the configured ``corpus_root()``.

Public API (for tests / programmatic use)
------------------------------------------
    enrich_date(messages: list) -> dict       # one date's events.json payload
    enrich_corpus(corpus_dir) -> dict         # walk a corpus, write files, stats
"""
import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

# Standalone-script config import: put pipeline/ on sys.path, then import the
# shared config loader. Wrapped so the module is still importable (and the
# heuristic functions still testable) in an environment with no config file.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
try:  # pragma: no cover - exercised only when a config file is present
    from _config import corpus_root as _corpus_root
except Exception:  # pragma: no cover
    _corpus_root = None


# ── Heuristic word lists ───────────────────────────────────────────────────
# Deliberately small and blunt. Lowercased; matched as whole words.

POSITIVE_CUES = {
    "thanks", "thank", "great", "good", "wonderful", "appreciate",
    "appreciated", "love", "happy", "glad", "pleased", "perfect",
    "excellent", "agree", "yes", "welcome", "kind", "helpful",
}

NEGATIVE_CUES = {
    "terrible", "awful", "horrible", "disgusting", "hate", "hateful",
    "angry", "wrong", "unacceptable", "bad", "worse", "worst", "never",
    "annoyed", "frustrated", "upset", "ridiculous", "nonsense", "garbage",
    "ignored", "late", "fault", "blame", "disappointed",
}

# Speech-act keyword cues.
COMMISSIVE_CUES = {"will", "promise", "commit", "guarantee", "i'll", "we'll"}
EXPRESSIVE_CUES = {"feel", "felt", "sorry", "hurt", "love", "hate",
                   "appreciate", "afraid", "worried", "glad"}
DECLARATIVE_CUES = {"hereby", "declare", "pronounce", "resign", "appoint"}

# Topic keyword buckets. First bucket whose keyword is present wins; a message
# with no bucket keyword falls through to "general".
TOPIC_BUCKETS = [
    ("billing", {"invoice", "payment", "pay", "paid", "bill", "billing",
                 "charge", "refund", "cost", "fee", "owe", "balance"}),
    ("scheduling", {"schedule", "meeting", "meet", "appointment", "calendar",
                    "time", "date", "reschedule", "availability", "deadline"}),
    ("logistics", {"address", "delivery", "deliver", "ship", "shipping",
                   "pickup", "location", "office", "key", "access"}),
    ("documents", {"document", "file", "attachment", "contract", "form",
                   "report", "paperwork", "signature", "sign", "pdf"}),
]
GENERAL_TOPIC = "general"

# Repair cues.
APOLOGY_CUES = {"sorry", "apologize", "apologise", "apology", "my bad",
                "my fault", "i was wrong"}
BID_CUES = {"let's", "lets", "let us", "can we", "shall we", "how about",
            "why don't we", "together"}

# Demand-withdraw cues.
DEMAND_CUES = {"need to", "have to", "must", "right now", "answer me",
               "you need", "respond", "immediately", "now!"}
WITHDRAW_CUES = {"whatever", "fine.", "don't want to talk",
                 "do not want to talk", "not discussing", "leave me alone",
                 "i'm done", "im done", "nothing to say", "forget it",
                 "drop it", "not now"}

# Severity bands for escalation runs, keyed off mean negative intensity.
_SEVERITY_BANDS = (  # (min_mean_abs_valence, label)
    (1.7, "high"),
    (1.3, "medium"),
    (0.0, "low"),
)


# ── Text utilities ─────────────────────────────────────────────────────────
def _words(text: str) -> list:
    """Lowercased alphanumeric word tokens (apostrophes kept for i'll/let's)."""
    out = []
    token = []
    for ch in text.lower():
        if ch.isalnum() or ch == "'":
            token.append(ch)
        else:
            if token:
                out.append("".join(token))
                token = []
    if token:
        out.append("".join(token))
    return out


def _speaker_for(direction: str) -> str:
    """Map a message direction to a party role key.

    'from' -> party_a (counterparty / inbound); anything else -> party_b
    (primary / outbound). Returns role keys only — never a real name.
    """
    return "party_a" if direction == "from" else "party_b"


def _is_tapback(body: str) -> bool:
    """iMessage-style reaction lines ('Liked "..."') carry no real content."""
    return body.strip().startswith((
        "Liked ", "Loved ", "Laughed at ", "Emphasized ",
        "Disliked ", "Questioned "))


# ── Heuristic: valence ─────────────────────────────────────────────────────
def score_valence(body: str) -> int:
    """Integer valence in [-2, +2] from positive/negative cue-word counts.

    net = (#positive cues) - (#negative cues), clamped to [-2, +2]. A message
    with no cue words scores 0 (neutral). Crude on purpose.
    """
    words = _words(body)
    pos = sum(1 for w in words if w in POSITIVE_CUES)
    neg = sum(1 for w in words if w in NEGATIVE_CUES)
    net = pos - neg
    return max(-2, min(2, net))


# ── Heuristic: speech act ──────────────────────────────────────────────────
def classify_act(body: str) -> str:
    """Classify a message's speech act.

    One of: assertive / directive / commissive / expressive / declarative.

    Priority order (first match wins):
      1. directive   — contains '?' (a request/question)
      2. declarative — performative cue ("hereby", "resign", ...)
      3. commissive  — speaker-commitment cue ("will", "promise", ...)
      4. expressive  — feeling cue ("feel", "sorry", "hurt", ...)
      5. assertive   — default: a plain statement of fact
    """
    text = body.lower()
    words = set(_words(body))
    if "?" in body:
        return "directive"
    if words & DECLARATIVE_CUES:
        return "declarative"
    if words & COMMISSIVE_CUES:
        return "commissive"
    if words & EXPRESSIVE_CUES:
        return "expressive"
    return "assertive"


# ── Heuristic: topic ───────────────────────────────────────────────────────
def classify_topic(body: str) -> str:
    """Bucket a message into a coarse topic by keyword match.

    Returns the first bucket whose keyword set intersects the message, or
    "general" if none do.
    """
    words = set(_words(body))
    for topic, keywords in TOPIC_BUCKETS:
        if words & keywords:
            return topic
    return GENERAL_TOPIC


# ── Heuristic: repair ──────────────────────────────────────────────────────
def classify_repair(body: str):
    """Detect a repair attempt in a single message.

    Returns "apology", "bid", or None. Apology cues take precedence over
    collaborative-bid cues so a "sorry, let's ..." message is coded once.
    """
    text = body.lower()
    if any(cue in text for cue in APOLOGY_CUES):
        return "apology"
    if any(cue in text for cue in BID_CUES):
        return "bid"
    return None


# ── Heuristic: demand / withdraw ───────────────────────────────────────────
def _is_demand(body: str) -> bool:
    """A pressuring directive: a question, or imperative-pressure phrasing."""
    text = body.lower()
    if "?" in body:
        return True
    return any(cue in text for cue in DEMAND_CUES)


def _is_withdraw(body: str) -> bool:
    """A withdrawing reply: shutdown / disengagement phrasing."""
    text = body.lower()
    return any(cue in text for cue in WITHDRAW_CUES)


# ── Date-level enrichment ──────────────────────────────────────────────────
def enrich_date(messages: list) -> dict:
    """Heuristically enrich one date's messages into an ``events.json`` payload.

    Parameters
    ----------
    messages:
        A list of message dicts in the ``messages.json`` schema — each with at
        least ``direction`` ('from'/'to') and ``body``. ``msg_index`` in the
        output is the 0-based position in this list.

    Returns
    -------
    dict
        The minimal ``pass1``/``pass3``/``pass4`` + ``_enrichment`` subset.
        Tapback / reaction lines are skipped (no speech act, no valence, etc.)
        but still occupy their index slot so indices stay aligned with
        ``messages``.
    """
    speech_acts = []
    valence = []
    topic_thread = []
    repair_sequences = []

    # thread_id assignment: one stable id per distinct topic, in first-seen
    # order. Deterministic because message order is deterministic.
    topic_to_thread = {}

    # Per-index valence cache so escalation / demand-withdraw can reuse it.
    valence_by_index = {}

    for idx, msg in enumerate(messages):
        body = msg.get("body", "") or ""
        if _is_tapback(body):
            continue
        speaker = _speaker_for(msg.get("direction", ""))

        # pass1 — speech act
        speech_acts.append({
            "msg_index": idx,
            "speaker": speaker,
            "act_type": classify_act(body),
        })

        # pass3 — valence
        val = score_valence(body)
        valence_by_index[idx] = val
        valence.append({
            "msg_index": idx,
            "speaker": speaker,
            "valence": val,
        })

        # pass4 — topic thread
        topic = classify_topic(body)
        if topic not in topic_to_thread:
            topic_to_thread[topic] = f"t{len(topic_to_thread) + 1}"
        topic_thread.append({
            "msg_index": idx,
            "topic": topic,
            "thread_id": topic_to_thread[topic],
        })

        # pass3 — repair sequence
        repair = classify_repair(body)
        if repair is not None:
            repair_sequences.append({"msg_index": idx, "type": repair})

    escalations = _detect_escalations(valence_by_index)
    demand_withdraw = _detect_demand_withdraw(messages)

    return {
        "pass1": {"speech_acts": speech_acts},
        "pass3": {
            "valence": valence,
            "escalations": escalations,
            "repair_sequences": repair_sequences,
        },
        "pass4": {
            "topic_thread": topic_thread,
            "demand_withdraw": demand_withdraw,
        },
        "_enrichment": {
            "backend": "stub",
            "enriched_at": datetime.now().isoformat(),
        },
    }


def _detect_escalations(valence_by_index: dict) -> list:
    """Find runs of >=3 consecutive negative-valence messages.

    A message is "negative" when its valence is < 0. Each maximal run of length
    >= 3 becomes one escalation span ``{start_index, end_index, severity}``.
    Severity is banded off the mean absolute valence of the run.
    """
    escalations = []
    if not valence_by_index:
        return escalations

    indices = sorted(valence_by_index)
    run = []  # list of (index, valence) currently in a negative streak

    def _flush(streak):
        if len(streak) < 3:
            return
        mean_abs = sum(abs(v) for _, v in streak) / len(streak)
        severity = next(label for floor, label in _SEVERITY_BANDS
                        if mean_abs >= floor)
        escalations.append({
            "start_index": streak[0][0],
            "end_index": streak[-1][0],
            "severity": severity,
        })

    for i in indices:
        v = valence_by_index[i]
        if v < 0:
            run.append((i, v))
        else:
            _flush(run)
            run = []
    _flush(run)
    return escalations


def _detect_demand_withdraw(messages: list) -> list:
    """Flag demand->withdraw adjacency pairs.

    Pattern: a *demand* message (a pressuring directive) immediately followed
    by a *withdraw* message (a disengaging reply) from the other party.
    Tapback lines are ignored when forming the adjacency pair.
    """
    patterns = []
    # Build (original_index, message) pairs excluding tapbacks.
    real = [(i, m) for i, m in enumerate(messages)
            if not _is_tapback((m.get("body", "") or ""))]

    for (i_a, m_a), (i_b, m_b) in zip(real, real[1:]):
        body_a = m_a.get("body", "") or ""
        body_b = m_b.get("body", "") or ""
        dir_a = m_a.get("direction", "")
        dir_b = m_b.get("direction", "")
        cross_party = dir_a in ("from", "to") and dir_b in ("from", "to") \
            and dir_a != dir_b
        if cross_party and _is_demand(body_a) and _is_withdraw(body_b):
            patterns.append({
                "start_index": i_a,
                "pattern": "demand_withdraw",
            })
    return patterns


# ── Corpus-level enrichment ────────────────────────────────────────────────
def _load_messages(messages_path: Path) -> list:
    """Read a ``messages.json`` file; tolerate both schema shapes.

    Accepts either ``{"messages": [...]}`` or a bare ``[...]`` list.
    """
    with open(messages_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        return data.get("messages", [])
    if isinstance(data, list):
        return data
    return []


def _is_date_folder(path: Path) -> bool:
    """True for a ``YYYY-MM-DD`` directory (the corpus date-folder convention).

    Internal bookkeeping folders (``_progress`` etc.) start with ``_`` and are
    rejected.
    """
    name = path.name
    return (path.is_dir()
            and not name.startswith("_")
            and len(name) == 10
            and name[4] == "-" and name[7] == "-"
            and name.replace("-", "").isdigit())


def enrich_corpus(corpus_dir) -> dict:
    """Enrich every date folder in a corpus, writing one ``events.json`` each.

    For each ``<corpus_dir>/<YYYY-MM-DD>/messages.json`` this computes the stub
    enrichment and writes ``events.json`` beside it. An existing
    ``events.json`` (e.g. partial output from the real passes) is **merged
    into**, not overwritten — only the ``pass1``/``pass3``/``pass4`` and
    ``_enrichment`` keys are replaced.

    Parameters
    ----------
    corpus_dir:
        Path to the organized corpus root (the parent of the date folders).

    Returns
    -------
    dict
        Stats: ``{"dates_enriched": int, "dates_skipped": int, "corpus": str}``.

    Raises
    ------
    FileNotFoundError / NotADirectoryError
        If ``corpus_dir`` does not exist or is not a directory.
    """
    corpus_dir = Path(corpus_dir)
    if not corpus_dir.exists():
        raise FileNotFoundError(f"corpus directory not found: {corpus_dir}")
    if not corpus_dir.is_dir():
        raise NotADirectoryError(f"not a directory: {corpus_dir}")

    enriched = 0
    skipped = 0
    for folder in sorted(corpus_dir.iterdir()):
        if not _is_date_folder(folder):
            continue
        messages_path = folder / "messages.json"
        if not messages_path.exists():
            skipped += 1
            continue

        messages = _load_messages(messages_path)
        events = enrich_date(messages)

        # Merge into any pre-existing events.json so real-pass output survives.
        events_path = folder / "events.json"
        merged = {}
        if events_path.exists():
            try:
                with open(events_path, "r", encoding="utf-8") as f:
                    existing = json.load(f)
                if isinstance(existing, dict):
                    merged = existing
            except (json.JSONDecodeError, OSError):
                merged = {}
        merged.update(events)

        with open(events_path, "w", encoding="utf-8") as f:
            json.dump(merged, f, indent=2, ensure_ascii=False)
        enriched += 1

    return {
        "dates_enriched": enriched,
        "dates_skipped": skipped,
        "corpus": str(corpus_dir),
    }


# ── CLI ────────────────────────────────────────────────────────────────────
def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Stub (offline, heuristic, no-LLM) enrichment for "
                    "ThreadTrace. For testing and demos only — not "
                    "analysis-grade.")
    parser.add_argument(
        "--corpus", default=None,
        help="Corpus root (parent of the YYYY-MM-DD date folders). "
             "Defaults to the configured corpus_root().")
    args = parser.parse_args(argv)

    if args.corpus is not None:
        corpus_dir = Path(args.corpus)
    elif _corpus_root is not None:
        corpus_dir = _corpus_root()
    else:
        parser.error("no --corpus given and no config available to "
                      "resolve corpus_root()")
        return 2  # pragma: no cover

    print(f"[stub_enrich] enriching corpus: {corpus_dir}")
    print("[stub_enrich] NOTE: heuristic stub output — NOT analysis-grade.")
    stats = enrich_corpus(corpus_dir)
    print(f"[stub_enrich] done: {stats['dates_enriched']} dates enriched, "
          f"{stats['dates_skipped']} skipped (no messages.json).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
