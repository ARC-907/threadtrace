# -*- coding: utf-8 -*-
"""Pass 1 -- Mechanical Classification (Dual-Endpoint capable)

The first enrichment pass of the ThreadTrace pipeline. Applies established
behavioral-coding rubrics literally to a two-party message transcript,
producing structured per-date classifications.

Inference endpoints come from the config layer (`llm_endpoints()`); the pass
can fan work out across any number of configured endpoints simultaneously.

Context sizing is dynamic: it defaults to a GPU-friendly floor but
automatically scales up when a specific request's content would cause
truncation. Output truncation is detected via done_reason='length' and retried
with a larger num_predict.

Dimensions extracted:
  1. speech_acts — per-message illocutionary classification
  2. gricean_compliance — per-party maxim adherence
  3. topic_selectivity — per-stimulus engagement classification
  4. adjacency_pairs — question-response pair typing
  5. defense_mechanisms — per-party Vaillant hierarchy tags
  6. linguistic_features — pronoun patterns, hedging, register

Model and worker counts are taken from the configured endpoint dicts.
"""
import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from threading import Lock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import (corpus_root, party_name, relationship_context,
                     llm_endpoints)

ORGANIZED = corpus_root()


def _resolve_endpoints():
    """Build the per-endpoint config dicts this pass needs.

    The config layer provides {name, url, model, workers, max_ctx}. This pass
    additionally needs num_ctx (a working floor), num_predict (an output
    ceiling) and status_url (a health-probe URL) — derive those here.
    """
    resolved = []
    for ep in llm_endpoints():
        max_ctx = ep.get("max_ctx", 16384)
        url = ep.get("url", "")
        status_url = url.rsplit("/api/", 1)[0] + "/status" if "/api/" in url else url
        resolved.append({
            "name": ep.get("name", "endpoint"),
            "url": url,
            "model": ep.get("model", ""),
            "workers": ep.get("workers", 1),
            "num_ctx": min(4096, max_ctx),   # default floor — scales up when needed
            "max_ctx": max_ctx,              # absolute ceiling
            "num_predict": 4000,             # output ceiling — scales down for small dates
            "status_url": status_url,
        })
    return resolved


# ── Endpoint configuration ────────────────────────────────────────────────
# Endpoints, models and worker counts all come from the config layer.
# Context and predict are DYNAMICALLY SIZED per-request — num_ctx/num_predict
# below are just floors/ceilings.
ENDPOINTS = _resolve_endpoints()
TOTAL_WORKERS = sum(ep["workers"] for ep in ENDPOINTS)

PROGRESS_FILE = ORGANIZED / "_pass1_progress.json"
FAILURE_LOG = ORGANIZED / "_pass1_failures.log"
RUN_LOG = ORGANIZED / "_pass1_run.log"
METRICS_LOG = ORGANIZED / "_pass1_metrics.log"

progress_lock = Lock()
log_lock = Lock()
metrics_lock = Lock()

# ── Per-endpoint throughput tracking ─────────────────────────────────────
endpoint_metrics = {}
for _ep in ENDPOINTS:
    endpoint_metrics[_ep["name"]] = {
        "completions": 0,
        "failures": 0,
        "total_inference_s": 0.0,
        "total_msgs": 0,
        "start_time": None,
    }


def record_metric(ep_name, success, inference_s, msg_count):
    """Thread-safe throughput metric recording."""
    with metrics_lock:
        m = endpoint_metrics[ep_name]
        if m["start_time"] is None:
            m["start_time"] = time.time()
        if success:
            m["completions"] += 1
        else:
            m["failures"] += 1
        m["total_inference_s"] += inference_s
        m["total_msgs"] += msg_count


def get_throughput_report():
    """Generate throughput report for all endpoints."""
    lines = []
    total_comp = 0
    total_fail = 0
    with metrics_lock:
        for ep_name, m in endpoint_metrics.items():
            if m["start_time"] is None:
                lines.append(f"  {ep_name}: not started")
                continue
            elapsed = time.time() - m["start_time"]
            rate = m["completions"] / (elapsed / 3600) if elapsed > 0 else 0
            avg_t = m["total_inference_s"] / max(1, m["completions"])
            lines.append(
                f"  {ep_name}: {m['completions']} OK / {m['failures']} FAIL | "
                f"{rate:.1f} dates/hr | avg {avg_t:.0f}s/date | {m['total_msgs']} msgs"
            )
            total_comp += m["completions"]
            total_fail += m["failures"]
    lines.insert(0, f"--- Throughput ({total_comp} OK / {total_fail} FAIL) ---")
    return "\n".join(lines)

# ── Sparse date bundling ─────────────────────────────────────────────────
SPARSE_THRESHOLD = 3  # dates with <= this many messages get bundled

# ── Token estimation & dynamic context sizing ────────────────────────────
# Rough: ~4 chars per token for English text.  The system prompt is ~2000 tokens.
_SYSTEM_PROMPT_TOKENS = None  # lazily computed once


def estimate_tokens(text):
    """Conservative token estimate (~3.5 chars/token to avoid under-counting)."""
    return len(text) // 3 + 1


def compute_num_predict(msg_count, max_predict=4000):
    """Scale output token budget based on message count.

    Each message produces ~40-60 tokens of output across all 6 rubrics.
    Small dates with few messages don't need 4000 output tokens.
    This saves generation time on throughput-limited endpoints.
    """
    estimated_output = max(500, msg_count * 60)  # ~60 tokens/msg across all rubrics
    return min(max_predict, estimated_output + 300)  # 300 token buffer


def compute_num_ctx(system_prompt, user_prompt, endpoint_cfg, num_predict_override=None):
    """Return the RIGHT-SIZED num_ctx for this specific call.

    Computes the actual context needed based on input + output token count,
    rounds up to nearest 1024, and caps at max_ctx. Does NOT default to
    the endpoint's num_ctx — returns the minimum needed context.

    This is critical for GPU performance: smaller KV caches = less
    memory pressure = faster prompt evaluation.
    """
    global _SYSTEM_PROMPT_TOKENS
    if _SYSTEM_PROMPT_TOKENS is None:
        _SYSTEM_PROMPT_TOKENS = estimate_tokens(system_prompt)

    input_tokens = _SYSTEM_PROMPT_TOKENS + estimate_tokens(user_prompt)
    num_predict = num_predict_override if num_predict_override else endpoint_cfg["num_predict"]
    needed = input_tokens + num_predict + 256  # 256 token safety margin
    max_ctx = endpoint_cfg.get("max_ctx", 16384)
    # Round up to nearest 1024
    scaled = ((needed + 1023) // 1024) * 1024
    # Floor at 2048, cap at max_ctx
    return max(2048, min(scaled, max_ctx))


def log(msg):
    line = f"{datetime.now().strftime('%H:%M:%S')} | {msg}"
    with log_lock:
        print(line, flush=True)
        with open(RUN_LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")


def build_system_prompt():
    """Build the Pass 1 system prompt with party names and relationship
    framing injected from the config layer at runtime."""
    party_a = party_name("counterparty")
    party_b = party_name("primary")
    return rf"""You are a behavioral research coder applying established clinical frameworks to text message transcripts. You apply coding rubrics literally, producing structured classifications. You do NOT soften, hedge, editorialize, or balance your codings. You code exactly what you observe.

CONTEXT: These are text messages between two people:
- Party A ("{party_a}") — messages marked with "← {party_a}"
- Party B ("{party_b}") — messages marked with "{party_b} →"
{relationship_context()}

CODING RUBRICS:

1. SPEECH ACT CLASSIFICATION (per message)
For each substantive message, classify its primary illocutionary force:
- assertive: stating facts, reporting, describing ("I sent the email", "She's doing fine")
- directive: requesting, commanding, suggesting action ("Can you pick her up?", "Let me know")
- commissive: promising, committing, offering ("I'll handle it", "I can drop her off")
- expressive: thanking, apologizing, congratulating, complaining ("Thanks!", "I'm sorry", "That's frustrating")
- declarative: changing state by utterance ("We're done discussing this", "I'm blocking you")
Output: list of {{msg_index, speaker, act_type}}

2. GRICEAN MAXIM COMPLIANCE (per party, per date)
Score each party's adherence to cooperative communication principles:
- quantity: Provides expected amount of information. 0=systematic withholding, 3=fully informative
- quality: Assertions are supported/truthful. 0=unsupported claims, 3=well-supported
- relation: Addresses what was actually asked. 0=ignores/drifts, 3=directly responsive
- manner: Communication is clear and orderly. 0=strategically ambiguous, 3=clear and organized
Output: {{party_a: {{quantity, quality, relation, manner}}, party_b: {{quantity, quality, relation, manner}}}}

3. TOPIC SELECTIVITY (per stimulus from either party)
For each question or request from one party, classify the other's response:
- engaged: substantively addressed the topic
- acknowledged: brief acknowledgment without substance ("ok", "got it")
- deflected: redirected to different topic
- ignored: no response to that specific point
- not_applicable: no response was expected (pure statement)
Output: list of {{stimulus_index, stimulus_speaker, response_type}}

4. ADJACENCY PAIR TYPING
For each question-answer or request-response pair:
- preferred: expected/cooperative response (answer to question, acceptance of request)
- dispreferred: unexpected/non-cooperative (refusal, deflection, non-answer)
- insertion: response delayed by intervening sequence
- absent: no response at all
Output: list of {{question_index, answer_index_or_null, pair_type}}

5. DEFENSE MECHANISM TAGS (per party, per date)
Classify any observable defense mechanisms using the Vaillant hierarchy. Use EXACT mechanism names:
- Pathological: denial, distortion, delusional_projection
- Immature: projection, passive_aggression, acting_out, fantasy, splitting, somatization
- Neurotic: rationalization, intellectualization, displacement, dissociation, reaction_formation, repression
- Mature: sublimation, humor, suppression, anticipation, altruism
Only tag mechanisms with clear textual evidence. Provide the exact quote.
Output: {{party_a: [{{mechanism, level, evidence_quote}}], party_b: [{{mechanism, level, evidence_quote}}]}}

6. LINGUISTIC FEATURES (per party)
- pronoun_pattern: dominant pronoun usage (I-focused, we-focused, you-focused, they-focused)
- hedging_frequency: none / low / moderate / high (words like "maybe", "I think", "I guess", "perhaps", "kind of")
- certainty_markers: none / low / moderate / high (words like "definitely", "obviously", "clearly", "always", "never")
- register: casual / neutral / formal / shifting
- vocabulary_complexity: simple / moderate / complex
Output: {{party_a: {{...}}, party_b: {{...}}}}

RULES:
- Code ONLY what is visible in the text. Do not infer unstated intentions.
- Use EXACT mechanism names from the Vaillant hierarchy — "some defensiveness" is not a valid code.
- If a date has very few messages, code what is there. Do not pad.
- Treat each date block independently when multiple dates are provided.
- Return ONLY valid JSON. No markdown, no explanation.

OUTPUT FORMAT (strict JSON):
{{
  "dates": {{
    "YYYY-MM-DD": {{
      "speech_acts": [{{"msg_index": 0, "speaker": "party_a", "act_type": "assertive"}}],
      "gricean_compliance": {{
        "party_a": {{"quantity": 2, "quality": 2, "relation": 3, "manner": 2}},
        "party_b": {{"quantity": 3, "quality": 3, "relation": 3, "manner": 3}}
      }},
      "topic_selectivity": [{{"stimulus_index": 0, "stimulus_speaker": "party_b", "response_type": "engaged"}}],
      "adjacency_pairs": [{{"question_index": 0, "answer_index": 1, "pair_type": "preferred"}}],
      "defense_mechanisms": {{
        "party_a": [{{"mechanism": "rationalization", "level": "neurotic", "evidence_quote": "exact quote"}}],
        "party_b": []
      }},
      "linguistic_features": {{
        "party_a": {{"pronoun_pattern": "I-focused", "hedging_frequency": "low", "certainty_markers": "none", "register": "casual", "vocabulary_complexity": "simple"}},
        "party_b": {{"pronoun_pattern": "I-focused", "hedging_frequency": "low", "certainty_markers": "none", "register": "casual", "vocabulary_complexity": "simple"}}
      }}
    }}
  }}
}}"""


SYSTEM_PROMPT = build_system_prompt()


def build_prompt_for_group(date_group):
    """Build prompt for a group of dates (may be 1 date or bundled sparse dates)."""
    lines = []
    total_msgs = 0
    label_to = f"{party_name('primary')} →"
    label_from = f"← {party_name('counterparty')}"

    for date, messages in date_group:
        substantive = []
        for m in messages:
            body = m.get("body", "")
            if m.get("direction") not in ("from", "to"):
                continue
            if body and any(body.startswith(p) for p in
                           ("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned")):
                continue
            substantive.append(m)

        lines.append(f"=== {date} ({len(substantive)} substantive messages) ===")
        for idx, m in enumerate(substantive):
            direction = label_to if m.get("direction") == "to" else label_from
            time_str = m.get("time", "??:??")
            body = m.get("body", "")
            msg_type = m.get("type", "text")
            if msg_type == "attachment":
                body = f"[{body}]" if body else "[attachment]"
            lines.append(f"  [{idx}] [{time_str}] {direction}: {body}")
        lines.append("")
        total_msgs += len(substantive)

    # Strong format reminder — smaller models lose track of long system prompts
    date_list = ", ".join(d for d, _ in date_group)
    lines.append("Apply all 6 coding rubrics (speech_acts, gricean_compliance, topic_selectivity, adjacency_pairs, defense_mechanisms, linguistic_features) to the messages above.")
    lines.append(f'Return ONLY JSON: {{"dates": {{"{date_list.split(",")[0].strip()}": {{...}}}}}}')

    return "\n".join(lines), total_msgs


MAX_RETRIES = 10  # generous retries for transient errors


def call_ollama(system_prompt, user_prompt, endpoint_cfg, msg_count=0):
    """Call an inference endpoint via chat API with exponential backoff.
    endpoint_cfg is a dict from ENDPOINTS with url, model, num_ctx, num_predict, name.
    Uses dynamic context sizing — defaults to endpoint's num_ctx but scales up
    automatically when the prompt + expected output would exceed it.
    """
    timeout_seconds = max(600, 120 + 30 * max(0, msg_count))  # ~30s per msg
    ep_name = endpoint_cfg["name"]

    # Dynamic sizing — right-size both predict and context per request
    effective_predict = compute_num_predict(msg_count, endpoint_cfg["num_predict"])
    effective_ctx = compute_num_ctx(system_prompt, user_prompt, endpoint_cfg,
                                    num_predict_override=effective_predict)
    log(f"    [{ep_name}] {msg_count} msgs -> ctx={effective_ctx}, predict={effective_predict}, "
        f"~{estimate_tokens(user_prompt)} user tokens")

    def _build_payload(ctx, predict):
        return json.dumps({
            "model": endpoint_cfg["model"],
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "stream": False,
            "format": "json",
            "options": {
                "temperature": 0.1,
                "num_predict": predict,
                "num_ctx": ctx,
            },
        }).encode("utf-8")

    payload = _build_payload(effective_ctx, effective_predict)

    content = ""
    for attempt in range(MAX_RETRIES + 1):
        backoff = min(120, 5 * (2 ** attempt))  # 5, 10, 20, 40, 80, 120, 120...
        try:
            req = urllib.request.Request(
                endpoint_cfg["url"],
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                result = json.loads(resp.read().decode("utf-8"))

                # ── Truncation detection ─────────────────────────────────
                done_reason = result.get("done_reason", "")
                if done_reason == "length":
                    log(f"    [{ep_name}] OUTPUT TRUNCATED (done_reason=length, "
                        f"ctx={effective_ctx}, predict={effective_predict})")
                    if attempt < MAX_RETRIES:
                        # Bump num_predict by 50% and recompute ctx
                        effective_predict = int(effective_predict * 1.5)
                        effective_ctx = compute_num_ctx(system_prompt, user_prompt,
                                                       endpoint_cfg,
                                                       num_predict_override=effective_predict)
                        payload = _build_payload(effective_ctx, effective_predict)
                        log(f"    [{ep_name}] retrying with predict={effective_predict}, ctx={effective_ctx}")
                        time.sleep(backoff)
                        continue
                    return {"error": "Output truncated even after bumping num_predict",
                            "raw": content[:500]}

                content = result.get("message", {}).get("content", "")
                parsed = json.loads(content)
                # Validate: reject empty or stub responses
                has_content = ("dates" in parsed) or any(
                    k in parsed for k in ("speech_acts", "gricean_compliance", "defense_mechanisms")
                )
                if not has_content:
                    raw_preview = content[:300].replace('\n', ' ')
                    if attempt < min(2, MAX_RETRIES):
                        log(f"    [{ep_name}] empty response attempt {attempt+1}, "
                            f"keys={list(parsed.keys())[:5]}, raw: {raw_preview}")
                        time.sleep(backoff)
                        continue
                    log(f"    [{ep_name}] empty response exhausted after {attempt+1} attempts, "
                        f"keys={list(parsed.keys())[:5]}")
                    return {"error": "Model returned empty/stub JSON", "raw": content[:500]}
                return parsed

        except json.JSONDecodeError as e:
            raw_preview = content[:200].replace('\n', ' ') if content else "(no content)"
            if attempt < MAX_RETRIES:
                log(f"    [{ep_name}] JSON parse fail attempt {attempt+1}: {e}, raw: {raw_preview}")
                time.sleep(backoff)
                continue
            return {"error": f"JSON parse failed: {str(e)}", "raw": content[:500]}
        except urllib.error.HTTPError as e:
            if e.code in (503, 429) and attempt < MAX_RETRIES:
                log(f"    [{ep_name}] {e.code} on attempt {attempt+1}, backoff {backoff}s")
                time.sleep(backoff)
                continue
            if attempt < MAX_RETRIES:
                log(f"    [{ep_name}] HTTP {e.code} attempt {attempt+1}, backoff {backoff}s")
                time.sleep(backoff)
                continue
            return {"error": f"HTTP {e.code}: {str(e)}"}
        except urllib.error.URLError as e:
            if attempt < MAX_RETRIES:
                if attempt == 0 or attempt % 3 == 0:
                    log(f"    [{ep_name}] URLError attempt {attempt+1}: {str(e)[:80]}, backoff {backoff}s")
                time.sleep(backoff)
                continue
            return {"error": f"Connection failed: {str(e)}"}
        except Exception as e:
            if attempt < MAX_RETRIES:
                log(f"    [{ep_name}] unexpected error attempt {attempt+1}: {e}")
                time.sleep(backoff)
                continue
            return {"error": f"Unexpected: {str(e)}"}

    return {"error": "All retries exhausted"}


def load_messages(date):
    """Load messages for a date."""
    fp = ORGANIZED / date / "messages.json"
    if not fp.exists():
        return []
    with open(fp, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        return data.get("messages", [])
    elif isinstance(data, list):
        return data
    return []


def load_progress():
    if PROGRESS_FILE.exists():
        with open(PROGRESS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"completed_dates": [], "failed_dates": [], "started_at": datetime.now().isoformat()}


def save_progress(progress):
    with progress_lock:
        with open(PROGRESS_FILE, "w", encoding="utf-8") as f:
            json.dump(progress, f, indent=2)


def build_date_groups(remaining_dates):
    """Bundle sparse dates with their nearest dense neighbor.
    Returns list of groups, where each group is [(date, messages), ...].
    """
    # Load message counts for all remaining dates
    date_info = []
    for d in remaining_dates:
        msgs = load_messages(d)
        date_info.append((d, msgs, len(msgs)))

    groups = []
    i = 0
    while i < len(date_info):
        d, msgs, count = date_info[i]
        if count > SPARSE_THRESHOLD:
            # Dense date — standalone group
            groups.append([(d, msgs)])
            i += 1
        else:
            # Sparse date — look for bundle opportunity
            bundle = [(d, msgs)]
            bundle_count = count
            j = i + 1
            # Grab consecutive sparse dates up to a reasonable bundle size
            while j < len(date_info) and date_info[j][2] <= SPARSE_THRESHOLD and bundle_count + date_info[j][2] <= 15:
                bundle.append((date_info[j][0], date_info[j][1]))
                bundle_count += date_info[j][2]
                j += 1
            # If next date is dense and bundle is tiny, attach sparse to it
            if len(bundle) == 1 and bundle_count <= 2 and j < len(date_info) and date_info[j][2] > SPARSE_THRESHOLD:
                bundle.append((date_info[j][0], date_info[j][1]))
                j += 1
            groups.append(bundle)
            i = j

    # Sort smallest-first: process easy dates first for fast throughput
    groups.sort(key=lambda g: sum(len(msgs) for _, msgs in g))
    return groups


def process_group(group, group_idx, total_groups, progress, endpoint_cfg):
    """Process one date group using the specified endpoint."""
    dates_in_group = [d for d, _ in group]
    ep_name = endpoint_cfg["name"]
    prompt, msg_count = build_prompt_for_group(group)

    if msg_count == 0:
        # No substantive messages — write skip entries
        for d, _ in group:
            events_file = ORGANIZED / d / "events.json"
            events = {}
            if events_file.exists():
                with open(events_file, "r", encoding="utf-8") as f:
                    events = json.load(f)
            events["pass1"] = {
                "status": "skipped",
                "reason": "no_substantive_messages",
                "scored_at": datetime.now().isoformat(),
            }
            with open(events_file, "w", encoding="utf-8") as f:
                json.dump(events, f, indent=2, ensure_ascii=False)
            with progress_lock:
                progress["completed_dates"].append(d)
        log(f"  [{group_idx}/{total_groups}] {','.join(dates_in_group)}: SKIPPED (no content)")
        return True

    t0 = time.time()
    result = call_ollama(SYSTEM_PROMPT, prompt, endpoint_cfg, msg_count=msg_count)
    inference_time = time.time() - t0

    if "error" in result:
        with progress_lock:
            for d in dates_in_group:
                progress["failed_dates"].append({"date": d, "error": result["error"]})
        with log_lock:
            with open(FAILURE_LOG, "a", encoding="utf-8") as fl:
                fl.write(f"{datetime.now().isoformat()} | {','.join(dates_in_group)} | msgs={msg_count} | ep={ep_name} | {result['error']}\n")
        log(f"  [{group_idx}/{total_groups}] [{ep_name}] {','.join(dates_in_group)}: FAIL ({msg_count} msgs, {inference_time:.0f}s) - {result['error'][:80]}")
        record_metric(ep_name, False, inference_time, msg_count)
        return False

    # Extract per-date results and write to events.json
    date_results = result.get("dates", {})
    # Handle case where model returns single-date result without wrapping
    if not date_results and len(dates_in_group) == 1:
        if any(k in result for k in ("speech_acts", "gricean_compliance", "defense_mechanisms")):
            date_results = {dates_in_group[0]: result}
        else:
            with progress_lock:
                for d in dates_in_group:
                    progress["failed_dates"].append({"date": d, "error": "empty_response"})
            log(f"  [{group_idx}/{total_groups}] {','.join(dates_in_group)}: FAIL (empty model output)")
            return False

    for d, _ in group:
        events_file = ORGANIZED / d / "events.json"
        events = {}
        if events_file.exists():
            with open(events_file, "r", encoding="utf-8") as f:
                events = json.load(f)

        d_result = date_results.get(d, {"status": "no_data_in_response"})
        d_result["scored_at"] = datetime.now().isoformat()
        d_result["model"] = endpoint_cfg["model"]
        d_result["inference_seconds"] = round(inference_time, 1)
        d_result["endpoint"] = ep_name
        d_result["group_dates"] = dates_in_group if len(dates_in_group) > 1 else None

        events["pass1"] = d_result
        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(events, f, indent=2, ensure_ascii=False)

        with progress_lock:
            progress["completed_dates"].append(d)

    log(f"  [{group_idx}/{total_groups}] [{ep_name}] {','.join(dates_in_group)}: OK ({msg_count} msgs, {inference_time:.0f}s)")
    record_metric(ep_name, True, inference_time, msg_count)
    return True


def main():
    log("=" * 60)
    log("Pass 1 — Mechanical Classification")
    for ep in ENDPOINTS:
        log(f"  {ep['name']}: {ep['url']} ({ep['workers']} workers, {ep['num_ctx']} ctx, {ep['model']})")
    log(f"Total workers: {TOTAL_WORKERS}")
    log("=" * 60)

    if not ENDPOINTS:
        log("FATAL: No endpoints configured!")
        return

    # Verify endpoint connectivity
    available_endpoints = []
    for ep in ENDPOINTS:
        log(f"Checking {ep['name']} endpoint...")
        try:
            req = urllib.request.Request(ep["status_url"])
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read()
            log(f"  {ep['name']}: OK")
            available_endpoints.append(ep)
        except Exception as e:
            log(f"  {ep['name']}: UNREACHABLE ({e})")
            log(f"  Will proceed without {ep['name']}.")

    if not available_endpoints:
        log("FATAL: No endpoints available!")
        return

    actual_workers = sum(ep["workers"] for ep in available_endpoints)
    log(f"Available endpoints: {len(available_endpoints)}, total workers: {actual_workers}")

    # Get all date folders
    dates = sorted([d.name for d in ORGANIZED.iterdir()
                    if d.is_dir() and len(d.name) == 10 and d.name[4] == "-"
                    and not d.name.startswith("_")])

    progress = load_progress()
    if progress["failed_dates"]:
        log(f"Clearing {len(progress['failed_dates'])} previously failed dates for retry")
        progress["failed_dates"] = []
    completed = set(progress["completed_dates"])

    # Sync progress with actual files
    for d in dates:
        if d in completed:
            continue
        ef = ORGANIZED / d / "events.json"
        if ef.exists():
            with open(ef, "r", encoding="utf-8") as f:
                edata = json.load(f)
            if "pass1" in edata:
                completed.add(d)
                if d not in progress["completed_dates"]:
                    progress["completed_dates"].append(d)

    remaining = [d for d in dates if d not in completed]
    log(f"Total dates: {len(dates)}")
    log(f"Already completed: {len(completed)}")
    log(f"Remaining: {len(remaining)}")

    if not remaining:
        log("All dates already scored!")
        return

    # Build date groups (sparse bundling)
    groups = build_date_groups(remaining)
    log(f"Date groups formed: {len(groups)} (from {len(remaining)} dates)")
    save_progress(progress)

    start_time = time.time()
    success_count = 0
    fail_count = 0
    failed_groups = []

    def run_groups(group_list, pass_label=""):
        nonlocal success_count, fail_count
        # Partition groups across endpoints round-robin
        ep_queues = {ep["name"]: [] for ep in available_endpoints}
        ep_list = list(available_endpoints)
        for gi, group in enumerate(group_list):
            ep = ep_list[gi % len(ep_list)]
            ep_queues[ep["name"]].append((gi + 1, group, ep))

        # Launch one thread pool per endpoint with its own worker count
        all_futures = {}
        executors = []
        for ep in available_endpoints:
            queue = ep_queues[ep["name"]]
            if not queue:
                continue
            executor = ThreadPoolExecutor(max_workers=ep["workers"])
            executors.append(executor)
            for gi, group, ep_cfg in queue:
                future = executor.submit(
                    process_group, group, gi, len(group_list), progress, ep_cfg
                )
                all_futures[future] = (gi, group)

        for future in as_completed(all_futures):
            gi, group = all_futures[future]
            try:
                ok = future.result()
                if ok:
                    success_count += 1
                else:
                    fail_count += 1
                    failed_groups.append(group)
            except Exception as e:
                fail_count += 1
                failed_groups.append(group)
                log(f"  {pass_label}Group {gi}: EXCEPTION - {e}")

            # Save progress and print throughput every 10 completions
            if (success_count + fail_count) % 10 == 0:
                save_progress(progress)
                log(get_throughput_report())
                # Also write metrics to dedicated log
                with log_lock:
                    with open(METRICS_LOG, "a", encoding="utf-8") as mf:
                        mf.write(f"{datetime.now().isoformat()} | {get_throughput_report()}\n")

        for executor in executors:
            executor.shutdown(wait=False)

    run_groups(groups)

    # Retry failed groups up to 2 more times
    for retry_round in range(1, 3):
        if not failed_groups:
            break
        retry_list = failed_groups[:]
        failed_groups.clear()
        fail_count = 0
        log(f"\n--- Retry round {retry_round}: {len(retry_list)} groups ---")
        time.sleep(30)  # cool-down before retry
        run_groups(retry_list, pass_label=f"[R{retry_round}] ")

    progress["completed_at"] = datetime.now().isoformat()
    save_progress(progress)

    elapsed = time.time() - start_time
    log(f"\nDone! Processed {success_count} groups in {elapsed/60:.1f} minutes")
    log(f"Failed: {fail_count}")
    log(f"Total dates completed: {len(progress['completed_dates'])}")
    log(get_throughput_report())

    # Write final metrics
    with open(METRICS_LOG, "a", encoding="utf-8") as mf:
        mf.write(f"\n{'='*60}\n")
        mf.write(f"FINAL REPORT: {datetime.now().isoformat()}\n")
        mf.write(f"Wall clock: {elapsed/60:.1f} minutes\n")
        mf.write(f"Success: {success_count}, Failed: {fail_count}\n")
        mf.write(get_throughput_report() + "\n")
        mf.write(f"{'='*60}\n")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        with open(RUN_LOG, "a", encoding="utf-8") as f:
            f.write(f"FATAL: {e}\n")
        raise
