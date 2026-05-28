# -*- coding: utf-8 -*-
"""Ingest stage — Step 7: LLM-driven behavioral construct scoring.

Uses a configured LLM endpoint to score each date's content across multiple
behavioral and psychological dimensions. Scores are written to events.json
under the 'llm_constructs' key.

Dimensions scored:
1. validation (0-5) — acknowledgment, empathy, affirming the other's experience
2. autonomy_support (0-5) — respecting the other's agency, no coercion
3. pursuit_restraint (0-5) — appropriate spacing, not over-pursuing
4. privacy_respect (0-5) — honoring boundaries, personal space
5. collaborative_problem_solving (0-5) — working together toward solutions
6. attachment_signal (secure/anxious/avoidant/disorganized/minimal)
7. communication_style (assertive/passive/aggressive/passive-aggressive/mixed)
8. gottman_indicators (criticism/contempt/defensiveness/stonewalling present)
9. emotional_regulation (regulated/dysregulated/suppressed/escalating)
10. relational_posture (approach/withdraw/maintain/oscillate)
11. warmth_level (0-5) — genuine emotional warmth vs transactional
12. conflict_intensity (0-5) — degree of conflict or tension present

Party keys in the output JSON: party_a = counterparty (inbound, direction
'from'); party_b = primary side (outbound, direction 'to').

Model and endpoint are taken from the configured LLM endpoints.

Usage:
    python step7_llm_construct_scoring.py [--corpus-dir DIR] [--model NAME]

Defaults:
    --corpus-dir  = corpus_root() from config
    --model       = model from the first configured LLM endpoint
"""
import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root, llm_endpoints, party_name, relationship_context


def _primary_endpoint() -> dict:
    """First configured LLM endpoint, or a sensible local default."""
    eps = llm_endpoints()
    if eps:
        return eps[0]
    return {
        "name": "local",
        "url": "http://localhost:11434/api/generate",
        "model": "qwen2.5:14b-instruct",
        "workers": 2,
        "max_ctx": 16384,
    }


_ENDPOINT = _primary_endpoint()
# Generate endpoint — normalize a chat URL to the /api/generate path if needed.
_EP_URL = _ENDPOINT.get("url", "http://localhost:11434/api/generate")
OLLAMA_URL = re.sub(r"/api/chat$", "/api/generate", _EP_URL)
if not re.search(r"/api/generate$", OLLAMA_URL):
    OLLAMA_URL = re.sub(r"/(api|v1)(/.*)?$", "", OLLAMA_URL.rstrip("/")) + "/api/generate"
MODEL = _ENDPOINT.get("model", "qwen2.5:14b-instruct")


def _resolve_paths(corpus_dir):
    """Resolve the organized corpus dir and the progress/log file paths."""
    organized = (corpus_dir or corpus_root()).resolve()
    return {
        "organized": organized,
        "progress": organized / "_llm_scoring_progress.json",
        "failures": organized / "_llm_failures.log",
        "run_log": organized / "_llm_run.log",
    }


def make_logger(run_log_path):
    """Build a log() function bound to a run-log file path."""
    def log(msg):
        line = f"{datetime.now().strftime('%H:%M:%S')} | {msg}"
        print(line, flush=True)
        with open(run_log_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    return log


def build_system_prompt():
    """Build the scoring system prompt, injecting party names and the
    relationship context from config."""
    party_a = party_name("counterparty")
    party_b = party_name("primary")
    context = relationship_context()
    return f"""You are a behavioral analysis system trained in attachment theory (Bowlby, Ainsworth, Hazan & Shaver, Bartholomew & Horowitz), Gottman's relationship research (Four Horsemen, repair attempts, emotional bids), communication pattern analysis, and emotion regulation frameworks.

You are analyzing daily text message exchanges between two parties:
- {party_b} (the primary / corpus owner, messages marked "to")
- {party_a} (the counterparty, messages marked "from")

Relationship context: {context}. Their communication spans logistical coordination, emotional exchanges, and occasional conflict.

SCORING FRAMEWORK:

**Five Core Constructs (0-5 scale each, scored for BOTH parties separately):**
1. VALIDATION — Acknowledging the other's experience, feelings, or perspective. Cues: "appreciate you", "thanks for", "I hear you", affirming statements. 0=absent, 5=extensive/genuine.
2. AUTONOMY_SUPPORT — Respecting the other's agency and decision-making. Cues: "whatever works", "your call", "no rush", offering choices. 0=controlling/coercive, 5=deeply respectful of autonomy.
3. PURSUIT_RESTRAINT — Appropriate message spacing, not over-pursuing when no response. Cues: single check-ins, giving space, not double/triple texting when ignored. 0=excessive pursuit, 5=excellent restraint.
4. PRIVACY_RESPECT — Honoring boundaries around personal space, information, and logistics. Cues: neutral meeting spots, respecting stated limits. 0=boundary violations, 5=strongly respectful.
5. COLLABORATIVE_PROBLEM_SOLVING — Working together to resolve issues. Cues: "let's figure", "we can work", joint planning. 0=unilateral/adversarial, 5=genuinely collaborative.

**Attachment Signal** (per party): secure / anxious / avoidant / disorganized / minimal
- Assess based on proximity-seeking, protest behavior, withdrawal patterns, bid/response dynamics

**Communication Style** (per party): assertive / passive / aggressive / passive-aggressive / mixed
- Based on how needs are expressed, conflict approach, "I" vs "you" statements

**Gottman Indicators** (list any present): criticism / contempt / defensiveness / stonewalling / repair_attempt / emotional_bid / bid_turning_toward / bid_turning_away
- Only list indicators actually present in the text

**Emotional Regulation** (per party): regulated / dysregulated / suppressed / escalating
- How emotions are managed within the exchange

**Relational Posture** (per party): approach / withdraw / maintain / oscillate
- Overall orientation toward the other party in this exchange

**Warmth Level** (overall, 0-5): Genuine emotional warmth vs purely transactional
**Conflict Intensity** (overall, 0-5): Degree of tension or conflict present

RULES:
- Score ONLY what is visible in the messages. Do not infer unstated emotions.
- If messages are purely logistical with no emotional content, constructs should be scored low (1-2) not zero — logistics still reflect relational posture.
- If there are very few messages (<3), note this and score conservatively.
- Provide a brief evidence quote (max 60 chars) for each non-zero construct score.
- Return ONLY valid JSON. No markdown, no explanation outside JSON.

OUTPUT FORMAT (strict JSON):
{{
  "party_b": {{
    "validation": {{"score": 0, "evidence": ""}},
    "autonomy_support": {{"score": 0, "evidence": ""}},
    "pursuit_restraint": {{"score": 0, "evidence": ""}},
    "privacy_respect": {{"score": 0, "evidence": ""}},
    "collaborative_problem_solving": {{"score": 0, "evidence": ""}},
    "attachment_signal": "minimal",
    "communication_style": "assertive",
    "emotional_regulation": "regulated",
    "relational_posture": "maintain"
  }},
  "party_a": {{
    "validation": {{"score": 0, "evidence": ""}},
    "autonomy_support": {{"score": 0, "evidence": ""}},
    "pursuit_restraint": {{"score": 0, "evidence": ""}},
    "privacy_respect": {{"score": 0, "evidence": ""}},
    "collaborative_problem_solving": {{"score": 0, "evidence": ""}},
    "attachment_signal": "minimal",
    "communication_style": "assertive",
    "emotional_regulation": "regulated",
    "relational_posture": "maintain"
  }},
  "gottman_indicators": [],
  "warmth_level": 0,
  "conflict_intensity": 0,
  "day_summary": "Brief 1-sentence behavioral summary"
}}"""


def build_user_prompt(date, messages, events_context=None):
    """Build the user prompt with the date's messages."""
    primary = party_name("primary")
    counterparty = party_name("counterparty")
    lines = [f"Date: {date}\n"]

    if not messages:
        lines.append("No messages on this date.")
        return "\n".join(lines)

    # Filter tapback reactions — they're noise for scoring
    substantive = []
    for m in messages:
        body = m.get("body", "")
        if m.get("direction") not in ("from", "to"):
            continue
        if body and any(body.startswith(p) for p in
                        ("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned")):
            continue
        substantive.append(m)

    lines.append(f"Messages ({len(substantive)} substantive of {len(messages)} total):\n")
    for m in substantive:
        direction = f"{primary} →" if m.get("direction") == "to" else f"← {counterparty}"
        time_str = m.get("time", "??:??")
        body = m.get("body", "")
        msg_type = m.get("type", "text")
        if msg_type == "attachment":
            body = f"[{body}]" if body else "[attachment]"
        lines.append(f"[{time_str}] {direction}: {body}")

    # Add structured event context if available
    if events_context:
        sym_events = events_context.get("sym_events", [])
        if sym_events:
            lines.append(f"\nStructured Events ({len(sym_events)}):")
            for ev in sym_events[:10]:  # Cap at 10
                lines.append(f"  - [{ev.get('event_type','?')}/{ev.get('subtype','?')}] {ev.get('content_summary','')[:120]}")

    return "\n".join(lines)


def call_llm(system_prompt, user_prompt, model, msg_count=0, retries=3):
    """Call the LLM endpoint and return parsed JSON response.
    Timeout scales with message count to handle dense days."""
    # Adaptive timeout: base 180s + 2s per message beyond 30
    timeout_seconds = max(180, 180 + 2 * max(0, msg_count - 30))

    payload = json.dumps({
        "model": model,
        "prompt": user_prompt,
        "system": system_prompt,
        "stream": False,
        "options": {
            "temperature": 0.1,
            "num_predict": 1500,
        },
        "format": "json",
    }).encode("utf-8")

    response_text = ""
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(
                OLLAMA_URL,
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                result = json.loads(resp.read().decode("utf-8"))
                response_text = result.get("response", "")

                # Parse JSON from response
                parsed = json.loads(response_text)
                return parsed

        except json.JSONDecodeError as e:
            if attempt < retries:
                time.sleep(3)
                continue
            return {"error": f"JSON parse failed: {str(e)}", "raw": response_text[:500]}
        except urllib.error.URLError as e:
            if attempt < retries:
                time.sleep(10)  # Longer backoff for connection/timeout errors
                continue
            return {"error": f"Connection failed: {str(e)}"}
        except Exception as e:
            if attempt < retries:
                time.sleep(5)
                continue
            return {"error": f"Unexpected: {str(e)}"}

    return {"error": "All retries exhausted"}


def load_progress(progress_file):
    """Load progress tracking file."""
    if progress_file.exists():
        with open(progress_file, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"completed_dates": [], "failed_dates": [], "started_at": datetime.now().isoformat()}


def save_progress(progress, progress_file):
    """Save progress tracking file."""
    with open(progress_file, "w", encoding="utf-8") as f:
        json.dump(progress, f, indent=2)


def main():
    parser = argparse.ArgumentParser(
        description="LLM-driven behavioral construct scoring for all date folders."
    )
    parser.add_argument(
        "--corpus-dir",
        type=Path,
        default=None,
        help="Organized corpus directory (date folders). Defaults to corpus_root().",
    )
    parser.add_argument(
        "--model",
        type=str,
        default=MODEL,
        help=f"LLM model for construct scoring. Default: {MODEL}",
    )
    args = parser.parse_args()

    model = args.model

    paths = _resolve_paths(args.corpus_dir)
    organized = paths["organized"]
    progress_file = paths["progress"]
    failure_log = paths["failures"]
    log = make_logger(paths["run_log"])

    system_prompt = build_system_prompt()

    # Get all date folders
    dates = sorted([d.name for d in organized.iterdir()
                    if d.is_dir() and len(d.name) == 10 and d.name[4] == "-"
                    and not d.name.startswith("_")])

    progress = load_progress(progress_file)
    # On restart: clear failed_dates so they get retried
    if progress["failed_dates"]:
        log(f"Clearing {len(progress['failed_dates'])} previously failed dates for retry")
        progress["failed_dates"] = []
    completed = set(progress["completed_dates"])

    # Also skip any dates that already have llm_constructs in their events.json
    # (handles cases where progress file is stale)
    for d in dates:
        if d in completed:
            continue
        ef = organized / d / "events.json"
        if ef.exists():
            with open(ef, "r", encoding="utf-8") as f:
                edata = json.load(f)
            if "llm_constructs" in edata:
                completed.add(d)
                if d not in progress["completed_dates"]:
                    progress["completed_dates"].append(d)

    remaining = [d for d in dates if d not in completed]

    log(f"Total dates: {len(dates)}")
    log(f"Already completed: {len(completed)}")
    log(f"Remaining: {len(remaining)}")
    log(f"Model: {model}")
    log(f"Started: {progress['started_at']}")

    if not remaining:
        log("All dates already scored!")
        return

    save_progress(progress, progress_file)
    start_time = time.time()
    batch_count = 0
    consecutive_errors = 0

    for i, date in enumerate(remaining):
        folder = organized / date
        messages_file = folder / "messages.json"
        events_file = folder / "events.json"

        # Load messages
        messages = []
        if messages_file.exists():
            with open(messages_file, "r", encoding="utf-8") as f:
                mdata = json.load(f)
            if isinstance(mdata, dict):
                messages = mdata.get("messages", [])
            elif isinstance(mdata, list):
                messages = mdata

        # Load events context (for structured-event enrichment)
        events_context = {}
        if events_file.exists():
            with open(events_file, "r", encoding="utf-8") as f:
                events_context = json.load(f)

        # Double-check: skip if already scored (belt and suspenders)
        if "llm_constructs" in events_context:
            completed.add(date)
            continue

        # Build prompt
        user_prompt = build_user_prompt(date, messages, events_context)

        # Skip if no messages and no structured events
        if not messages and not events_context.get("sym_events"):
            # Write minimal entry
            events_context["llm_constructs"] = {
                "status": "skipped",
                "reason": "no_messages_or_events",
                "scored_at": datetime.now().isoformat(),
            }
            with open(events_file, "w", encoding="utf-8") as f:
                json.dump(events_context, f, indent=2, ensure_ascii=False)
            progress["completed_dates"].append(date)
            completed.add(date)
            log(f"  [{i+1}/{len(remaining)}] {date}: SKIPPED (no content)")
            continue

        # Call LLM with adaptive timeout based on message count
        t0 = time.time()
        result = call_llm(system_prompt, user_prompt, model, msg_count=len(messages))
        inference_time = time.time() - t0

        if "error" in result:
            consecutive_errors += 1
            progress["failed_dates"].append({"date": date, "error": result["error"]})
            # Log failure to persistent file
            with open(failure_log, "a", encoding="utf-8") as fl:
                fl.write(f"{datetime.now().isoformat()} | {date} | msgs={len(messages)} | {result['error']}\n")
            log(f"  [{i+1}/{len(remaining)}] {date}: FAIL ({consecutive_errors} consec, {len(messages)} msgs, {inference_time:.0f}s) - {result['error'][:80]}")
            if consecutive_errors >= 10:
                log("10 consecutive errors, stopping.")
                save_progress(progress, progress_file)
                return
            continue

        # Add metadata
        result["scored_at"] = datetime.now().isoformat()
        result["model"] = model
        result["message_count"] = len(messages)
        result["inference_seconds"] = round(inference_time, 1)

        # Write to events.json
        events_context["llm_constructs"] = result
        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(events_context, f, indent=2, ensure_ascii=False)

        progress["completed_dates"].append(date)
        completed.add(date)
        batch_count += 1
        consecutive_errors = 0  # Reset on success

        # Progress reporting
        elapsed = time.time() - start_time
        rate = batch_count / elapsed if elapsed > 0 else 0
        eta_seconds = (len(remaining) - i - 1) / rate if rate > 0 else 0
        eta_minutes = eta_seconds / 60

        log(f"  [{i+1}/{len(remaining)}] {date}: OK ({len(messages)} msgs, {inference_time:.0f}s) | {rate:.4f}/s | ETA: {eta_minutes:.0f}min")
        if (i + 1) % 25 == 0:
            save_progress(progress, progress_file)

    # Final save
    progress["completed_at"] = datetime.now().isoformat()
    save_progress(progress, progress_file)

    elapsed = time.time() - start_time
    failed_count = len(progress.get('failed_dates', []))
    log(f"\nDone! Scored {batch_count} dates in {elapsed/60:.1f} minutes")
    log(f"Failed: {failed_count}")
    print(f"Total completed: {len(progress['completed_dates'])}")


if __name__ == "__main__":
    main()
