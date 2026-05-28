# -*- coding: utf-8 -*-
"""Pass 3 — Dynamics (Lightweight Valence/Repair/Escalation)

The third enrichment pass of the ThreadTrace pipeline. Extracts high-value
relational features of a two-party message transcript:
  1. Per-message valence (-2 to +2)
  2. Repair sequences (negative → apology/reassurance)
  3. Escalation chains (consecutive negative runs)
  4. Initiative classification (who drives topic changes)
  5. Conversation session segmentation (30-min silence gaps)

This is deliberately lightweight — small output tokens, simple prompt —
so it runs comfortably on throughput-limited inference endpoints.

The inference endpoint, model and worker count come from the config layer
(`llm_endpoints()`).
"""
import json
import sys
import time
import urllib.error
import urllib.request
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
        max_ctx = ep.get("max_ctx", 8192)
        url = ep.get("url", "")
        status_url = url.rsplit("/api/", 1)[0] + "/status" if "/api/" in url else url
        resolved.append({
            "name": ep.get("name", "endpoint"),
            "url": url,
            "model": ep.get("model", ""),
            "workers": ep.get("workers", 1),
            "num_ctx": min(4096, max_ctx),  # working floor
            "max_ctx": max_ctx,             # absolute ceiling
            "num_predict": 2000,            # output ceiling (this pass is lean)
            "status_url": status_url,
        })
    return resolved


# ── Endpoint configuration ────────────────────────────────────────────────
ENDPOINTS = _resolve_endpoints()
TOTAL_WORKERS = sum(ep["workers"] for ep in ENDPOINTS)

PASS_KEY = "pass3"
PROGRESS_FILE = ORGANIZED / "_pass3_progress.json"
FAILURE_LOG = ORGANIZED / "_pass3_failures.log"
RUN_LOG = ORGANIZED / "_pass3_run.log"
METRICS_LOG = ORGANIZED / "_pass3_metrics.log"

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


def log(msg):
    ts = datetime.now().strftime("%H:%M:%S")
    line = f"{ts} | {msg}"
    print(line, flush=True)
    with log_lock:
        with open(RUN_LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")


def record_metric(ep_name, success, inference_s, msg_count):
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


# ── Token estimation ─────────────────────────────────────────────────────
def estimate_tokens(text):
    return len(text) // 4 + 1


def compute_num_ctx(system_prompt, user_prompt, endpoint_cfg, num_predict):
    sys_tokens = estimate_tokens(system_prompt)
    input_tokens = sys_tokens + estimate_tokens(user_prompt)
    needed = input_tokens + num_predict + 256  # safety margin
    # Round up to nearest 1024
    needed = ((needed + 1023) // 1024) * 1024
    floor = endpoint_cfg["num_ctx"]
    ceiling = endpoint_cfg["max_ctx"]
    return max(floor, min(needed, ceiling))


def compute_num_predict(msg_count, ceiling):
    """Scale output budget. This pass output is small — just valence array + dynamics."""
    if msg_count <= 3:
        return min(400, ceiling)
    elif msg_count <= 10:
        return min(600, ceiling)
    elif msg_count <= 25:
        return min(1000, ceiling)
    elif msg_count <= 50:
        return min(1500, ceiling)
    else:
        return min(2000, ceiling)


# ── System prompt — deliberately lean ────────────────────────────────────
def build_system_prompt():
    """Build the Pass 3 system prompt with party names and relationship
    framing injected from the config layer at runtime."""
    party_a = party_name("counterparty")
    party_b = party_name("primary")
    return rf"""You are a behavioral dynamics coder. Analyze text message transcripts and produce structured JSON codings. Code ONLY what you observe. Return ONLY valid JSON.

CONTEXT: Text messages between:
- Party A ("{party_a}") — messages marked "← {party_a}"
- Party B ("{party_b}") — messages marked "{party_b} →"
{relationship_context()}

CODING RUBRICS:

1. MESSAGE VALENCE (per message)
Rate each substantive message's emotional valence:
  -2 = strongly negative (hostile, contemptuous, attacking)
  -1 = mildly negative (frustrated, critical, dismissive, cold)
   0 = neutral (informational, logistical, flat)
  +1 = mildly positive (warm, friendly, appreciative, cooperative)
  +2 = strongly positive (loving, enthusiastic, deeply supportive)
Output: list of {{msg_index, speaker, valence}}

2. REPAIR SEQUENCES
A repair occurs when negative affect is followed by an attempt to restore connection:
  - apology: explicit "I'm sorry", "my bad"
  - reassurance: "it's okay", "we'll figure it out", "I understand"
  - bid: reaching out after silence/conflict with a neutral or warm message
  - humor: using humor to defuse tension
For each detected repair: {{initiator, type, trigger_index, repair_index, success: true/false}}
Output: list (may be empty)

3. ESCALATION RUNS
An escalation is 2+ consecutive negative messages (valence -1 or -2) from the same or alternating speakers without positive interruption.
For each detected run: {{start_index, end_index, length, speakers: [who participated], peak_valence: most negative value}}
Output: list (may be empty)

4. TOPIC INITIATIVE
Who introduces new topics or changes subject? For each topic shift:
  {{msg_index, speaker, topic_brief: "3-5 word topic description"}}
Output: list

5. SESSION BOUNDARIES
If there is a gap of 30+ minutes between messages within this day, mark it as a session boundary:
  {{boundary_after_index, gap_minutes}}
Output: list (may be empty)

RULES:
- Code ONLY what is visible in the text.
- Attachment-only messages with no text get valence 0.
- If a day has very few messages, most lists will be short or empty. That is correct.
- Return ONLY valid JSON. No markdown, no explanation.

OUTPUT FORMAT:
{{
  "valence": [{{"msg_index": 0, "speaker": "party_a", "valence": 1}}],
  "repairs": [],
  "escalations": [],
  "topic_initiatives": [{{"msg_index": 0, "speaker": "party_b", "topic_brief": "scheduling logistics"}}],
  "session_boundaries": []
}}"""


SYSTEM_PROMPT = build_system_prompt()

MAX_RETRIES = 8


def build_prompt(date, messages):
    """Build prompt for a single date."""
    substantive = []
    for m in messages:
        body = m.get("body", "")
        if m.get("direction") not in ("from", "to"):
            continue
        if body and any(body.startswith(p) for p in
                       ("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned")):
            continue
        substantive.append(m)

    label_to = f"{party_name('primary')} →"
    label_from = f"← {party_name('counterparty')}"
    lines = [f"=== {date} ({len(substantive)} substantive messages) ==="]
    for idx, m in enumerate(substantive):
        direction = label_to if m.get("direction") == "to" else label_from
        time_str = m.get("time", "??:??")
        body = m.get("body", "")
        msg_type = m.get("type", "text")
        if msg_type == "attachment":
            body = f"[{body}]" if body else "[attachment]"
        lines.append(f"  [{idx}] [{time_str}] {direction}: {body}")
    lines.append("")
    lines.append("Apply all 5 coding rubrics (valence, repairs, escalations, topic_initiatives, session_boundaries).")
    lines.append("Return ONLY JSON.")

    return "\n".join(lines), len(substantive)


def call_ollama(system_prompt, user_prompt, endpoint_cfg, msg_count=0):
    """Call an inference endpoint with retry logic."""
    timeout_seconds = max(600, 120 + 60 * max(0, msg_count))  # generous for slow nodes
    ep_name = endpoint_cfg["name"]

    effective_predict = compute_num_predict(msg_count, endpoint_cfg["num_predict"])
    effective_ctx = compute_num_ctx(system_prompt, user_prompt, endpoint_cfg, effective_predict)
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
        backoff = min(120, 5 * (2 ** attempt))
        try:
            req = urllib.request.Request(
                endpoint_cfg["url"],
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                result = json.loads(resp.read().decode("utf-8"))

                done_reason = result.get("done_reason", "")
                if done_reason == "length":
                    log(f"    [{ep_name}] OUTPUT TRUNCATED (done_reason=length, "
                        f"ctx={effective_ctx}, predict={effective_predict})")
                    if attempt < MAX_RETRIES:
                        effective_predict = int(effective_predict * 1.5)
                        effective_ctx = compute_num_ctx(system_prompt, user_prompt,
                                                       endpoint_cfg, effective_predict)
                        payload = _build_payload(effective_ctx, effective_predict)
                        log(f"    [{ep_name}] retrying with predict={effective_predict}, ctx={effective_ctx}")
                        time.sleep(backoff)
                        continue
                    return {"error": "Output truncated after max retries"}

                content = result.get("message", {}).get("content", "")
                parsed = json.loads(content)
                # Validate: must have valence key
                if "valence" not in parsed:
                    if attempt < min(2, MAX_RETRIES):
                        log(f"    [{ep_name}] missing 'valence' key, attempt {attempt+1}")
                        time.sleep(backoff)
                        continue
                    return {"error": "Model returned JSON without valence key", "raw": content[:500]}
                return parsed

        except json.JSONDecodeError as e:
            raw_preview = content[:200].replace('\n', ' ') if content else "(no content)"
            if attempt < MAX_RETRIES:
                log(f"    [{ep_name}] JSON parse fail attempt {attempt+1}: {e}")
                time.sleep(backoff)
                continue
            return {"error": f"JSON parse failed: {str(e)}", "raw": content[:500]}
        except urllib.error.HTTPError as e:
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


def process_date(date, date_idx, total_dates, progress, endpoint_cfg):
    """Process one date."""
    ep_name = endpoint_cfg["name"]
    msgs = load_messages(date)
    prompt, msg_count = build_prompt(date, msgs)

    if msg_count == 0:
        events_file = ORGANIZED / date / "events.json"
        events = {}
        if events_file.exists():
            with open(events_file, "r", encoding="utf-8") as f:
                events = json.load(f)
        events[PASS_KEY] = {
            "status": "skipped",
            "reason": "no_substantive_messages",
            "scored_at": datetime.now().isoformat(),
        }
        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(events, f, indent=2, ensure_ascii=False)
        with progress_lock:
            progress["completed_dates"].append(date)
        log(f"  [{date_idx}/{total_dates}] {date}: SKIPPED (no content)")
        return True

    t0 = time.time()
    result = call_ollama(SYSTEM_PROMPT, prompt, endpoint_cfg, msg_count=msg_count)
    inference_time = time.time() - t0

    if "error" in result:
        with progress_lock:
            progress["failed_dates"].append({"date": date, "error": result["error"]})
        with log_lock:
            with open(FAILURE_LOG, "a", encoding="utf-8") as fl:
                fl.write(f"{datetime.now().isoformat()} | {date} | msgs={msg_count} | ep={ep_name} | {result['error']}\n")
        log(f"  [{date_idx}/{total_dates}] [{ep_name}] {date}: FAIL ({msg_count} msgs, {inference_time:.0f}s) - {result['error'][:80]}")
        record_metric(ep_name, False, inference_time, msg_count)
        return False

    # Write to events.json
    events_file = ORGANIZED / date / "events.json"
    events = {}
    if events_file.exists():
        with open(events_file, "r", encoding="utf-8") as f:
            events = json.load(f)

    result["scored_at"] = datetime.now().isoformat()
    result["model"] = endpoint_cfg["model"]
    result["inference_seconds"] = round(inference_time, 1)
    result["endpoint"] = ep_name
    events[PASS_KEY] = result

    with open(events_file, "w", encoding="utf-8") as f:
        json.dump(events, f, indent=2, ensure_ascii=False)

    with progress_lock:
        progress["completed_dates"].append(date)

    log(f"  [{date_idx}/{total_dates}] [{ep_name}] {date}: OK ({msg_count} msgs, {inference_time:.0f}s)")
    record_metric(ep_name, True, inference_time, msg_count)
    return True


def main():
    log("=" * 60)
    log("Pass 3 — Dynamics (Valence/Repair/Escalation)")
    for ep in ENDPOINTS:
        log(f"  {ep['name']}: {ep['url']} ({ep['workers']} workers, {ep['model']})")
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
                status = json.loads(resp.read())
            log(f"  {ep['name']}: OK (queue: {status.get('waiting_count', '?')} waiting, "
                f"{status.get('active_count', '?')} active)")
            available_endpoints.append(ep)
        except Exception as e:
            log(f"  {ep['name']}: UNREACHABLE ({e})")

    if not available_endpoints:
        log("FATAL: No endpoints available!")
        return

    # Get all date folders
    dates = sorted([d.name for d in ORGANIZED.iterdir()
                    if d.is_dir() and len(d.name) == 10 and d.name[4] == "-"
                    and not d.name.startswith("_")])

    progress = load_progress()
    if progress["failed_dates"]:
        log(f"Clearing {len(progress['failed_dates'])} previously failed dates for retry")
        progress["failed_dates"] = []
    completed = set(progress["completed_dates"])

    # Sync with actual files
    for d in dates:
        if d in completed:
            continue
        ef = ORGANIZED / d / "events.json"
        if ef.exists():
            with open(ef, "r", encoding="utf-8") as f:
                edata = json.load(f)
            if PASS_KEY in edata:
                completed.add(d)
                if d not in progress["completed_dates"]:
                    progress["completed_dates"].append(d)

    remaining = [d for d in dates if d not in completed]

    # Sort smallest first for fast early wins
    date_sizes = []
    for d in remaining:
        msgs = load_messages(d)
        count = sum(1 for m in msgs if m.get("direction") in ("from", "to")
                    and not (m.get("body", "").startswith(("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned"))))
        date_sizes.append((d, count))
    date_sizes.sort(key=lambda x: x[1])
    remaining = [d for d, _ in date_sizes]

    log(f"Total dates: {len(dates)}")
    log(f"Already completed: {len(completed)}")
    log(f"Remaining: {len(remaining)}")

    if not remaining:
        log("All dates already scored!")
        return

    save_progress(progress)

    start_time = time.time()
    success_count = 0
    fail_count = 0
    failed_dates = []

    # Simple sequential processing — 1 worker on a slow node
    ep = available_endpoints[0]
    for idx, date in enumerate(remaining, 1):
        ok = process_date(date, idx, len(remaining), progress, ep)
        if ok:
            success_count += 1
        else:
            fail_count += 1
            failed_dates.append(date)

        if (success_count + fail_count) % 5 == 0:
            save_progress(progress)
            log(get_throughput_report())

    # Retry failed dates
    for retry_round in range(1, 3):
        if not failed_dates:
            break
        retry_list = failed_dates[:]
        failed_dates.clear()
        fail_count = 0
        log(f"\n--- Retry round {retry_round}: {len(retry_list)} dates ---")
        time.sleep(30)
        for idx, date in enumerate(retry_list, 1):
            ok = process_date(date, idx, len(retry_list), progress, ep)
            if ok:
                success_count += 1
            else:
                fail_count += 1
                failed_dates.append(date)

    progress["completed_at"] = datetime.now().isoformat()
    save_progress(progress)

    elapsed = time.time() - start_time
    log(f"\nDone! Processed {success_count} dates in {elapsed/60:.1f} minutes")
    log(f"Failed: {fail_count}")
    log(get_throughput_report())


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        with open(RUN_LOG, "a", encoding="utf-8") as f:
            f.write(f"FATAL: {e}\n")
        raise
