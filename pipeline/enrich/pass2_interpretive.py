"""
Pass 2 — Interpretive Analysis

The second enrichment pass of the ThreadTrace pipeline. Extracts deeper
behavioral interpretations of a two-party message transcript — codings that
require inference beyond the mechanical classification of Pass 1.

The inference endpoint, model and worker count come from the config layer
(`llm_endpoints()`).

Dimensions extracted:
  1. sasb_position — SASB interpersonal circumplex coding per party
  2. polyvagal_state — nervous system state inference per party
  3. cognitive_patterns — anchoring, sunk cost, prospect theory markers
  4. cbca_markers — credibility-based content analysis markers
  5. defense_cascade — current degradation position + predicted trajectory
  6. discourse_markers — hedging vs certainty, epistemic shifts
  7. complementarity — predicted vs actual interpersonal response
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


def _resolve_endpoint():
    """Pick the inference endpoint for this pass from the config layer.

    The config provides {name, url, model, workers, max_ctx}. This pass needs
    a generate-API URL and a num_ctx ceiling; derive both. Returns None if no
    endpoint is configured.
    """
    eps = llm_endpoints()
    if not eps:
        return None
    ep = eps[0]
    url = ep.get("url", "")
    # This pass uses the /api/generate endpoint shape.
    if url.endswith("/api/chat"):
        url = url[:-len("/api/chat")] + "/api/generate"
    return {
        "name": ep.get("name", "endpoint"),
        "url": url,
        "model": ep.get("model", ""),
        "workers": ep.get("workers", 1),
        "num_ctx": ep.get("max_ctx", 16384),
    }


_ENDPOINT = _resolve_endpoint()
MODEL = _ENDPOINT["model"] if _ENDPOINT else ""
ENDPOINT = _ENDPOINT["url"] if _ENDPOINT else ""
NUM_CTX = _ENDPOINT["num_ctx"] if _ENDPOINT else 16384
WORKERS = _ENDPOINT["workers"] if _ENDPOINT else 1

PROGRESS_FILE = ORGANIZED / "_pass2_progress.json"
FAILURE_LOG = ORGANIZED / "_pass2_failures.log"
RUN_LOG = ORGANIZED / "_pass2_run.log"

progress_lock = Lock()
log_lock = Lock()

SPARSE_THRESHOLD = 3


def log(msg):
    line = f"{datetime.now().strftime('%H:%M:%S')} | {msg}"
    with log_lock:
        print(line, flush=True)
        with open(RUN_LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")


def build_system_prompt():
    """Build the Pass 2 system prompt with party names and relationship
    framing injected from the config layer at runtime."""
    party_a = party_name("counterparty")
    party_b = party_name("primary")
    return rf"""You are an interpersonal behavior researcher applying clinical-grade analytical frameworks to text message transcripts between two people. You produce structured interpretive codings grounded in established theory. You do NOT soften findings, balance analyses between parties, or editorialize. You code the observed behavioral evidence.

CONTEXT: Text messages between:
- Party A ("{party_a}") — messages marked "← {party_a}"
- Party B ("{party_b}") — messages marked "{party_b} →"
{relationship_context()}

ANALYTICAL FRAMEWORKS:

1. SASB INTERPERSONAL POSITION (Structural Analysis of Social Behavior — Benjamin 1974, 1996)
SASB codes behavior on two dimensions: Affiliation (love ↔ hate) and Interdependence (enmeshment ↔ differentiation).
Three surfaces:
  - Other-focus (what I do TO you): Emancipate, Affirm, Active-Love, Protect, Control, Blame, Attack, Ignore
  - Self-focus (what I do WITH myself in relation to you): Separate, Disclose, Reactive-Love, Trust, Submit, Sulk, Recoil, Wall-Off
  - Introject (what I do TO myself): Self-Emancipate, Self-Affirm, Self-Love, Self-Protect, Self-Control, Self-Blame, Self-Attack, Self-Neglect

For each party, identify:
  - dominant_cluster: the primary SASB code observed (use exact names above)
  - surface: other / self / introject
  - secondary_cluster: if a blend is present
  - affiliation_valence: positive / negative / mixed
  - interdependence_valence: enmeshed / differentiated / mixed
Output: {{party_a: {{dominant_cluster, surface, secondary_cluster, affiliation_valence, interdependence_valence}}, party_b: {{...}}}}

2. POLYVAGAL STATE (Porges' Polyvagal Theory, applied to text)
Infer autonomic nervous system state from communication patterns:
  - ventral_vagal: social engagement — cooperative, responsive, flexible, warm, open to bids
  - sympathetic: fight/flight — defensive, rapid/abbreviated, aggressive, urgency, blame
  - dorsal_vagal: shutdown — non-responsive, withdrawn, disengaged, flat affect, minimal
  - blended: showing features of multiple states (specify which)
For each party: {{state, indicators: [list of specific textual cues]}}
Output: {{party_a: {{state, indicators}}, party_b: {{state, indicators}}}}

3. COGNITIVE PATTERN INDICATORS (Behavioral Decision Theory)
Scan for evidence of:
  - anchoring: establishing numerical or positional reference points that constrain the other's response space
  - sunk_cost: continuing a strategy/position because of prior investment rather than current merit
  - prospect_theory: operating in gain frame (risk-averse) vs loss frame (risk-seeking); loss aversion markers
  - status_quo_manipulation: attempting to establish a contested position as default through repetition or delay
  - cognitive_load: syntactic simplification, register shifts, errors suggesting resource depletion
For each detected pattern: {{pattern_type, party, evidence_quote, confidence: high/moderate/low}}
Output: list of detected patterns (may be empty)

4. CBCA MARKERS (Criteria-Based Content Analysis — Steller & Köhnken 1989)
Credibility markers — their PRESENCE increases credibility, their ABSENCE in lengthy correspondence is diagnostic:
  - spontaneous_corrections: self-correction mid-statement
  - admitted_lack_of_memory: acknowledging not remembering
  - unusual_detail: specific sensory or contextual detail beyond what's needed
  - embedded_reproductions: quoting others or reproducing dialogue
  - related_associations: tangential but related personal connections
  - subjective_experience: describing internal states, feelings during events
For each party: list of detected markers with evidence quotes
Output: {{party_a: [{{marker_type, evidence_quote}}], party_b: [{{marker_type, evidence_quote}}]}}

5. DEFENSE CASCADE POSITION (Vaillant hierarchy under pressure)
Defense mechanisms typically degrade under sustained pressure along predictable paths:
  Mature → Neurotic → Immature → Pathological
Based on available evidence across the exchange:
  - current_level: mature / neurotic / immature / pathological / none_detected
  - dominant_mechanism: specific mechanism name
  - pressure_direction: escalating / stable / de-escalating / not_applicable
  - predicted_next: if pressure increases, what mechanism is predicted next?
For each party: {{current_level, dominant_mechanism, pressure_direction, predicted_next}}
Output: {{party_a: {{...}}, party_b: {{...}}}}

6. DISCOURSE MARKERS (Pragmatic Linguistics)
  - hedging_examples: specific hedging phrases used ("I think", "maybe", "I guess", "sort of")
  - certainty_examples: specific certainty phrases used ("obviously", "clearly", "always", "definitely")
  - epistemic_stance: tentative / balanced / assertive / shifting
  - distancing_language: any shift from personal to impersonal framing ("I" → "we" → "the situation")
For each party: {{hedging_examples, certainty_examples, epistemic_stance, distancing_language}}
Output: {{party_a: {{...}}, party_b: {{...}}}}

7. COMPLEMENTARITY ASSESSMENT (SASB Complementarity Principle)
The SASB model predicts that certain behaviors PULL specific responses:
  - Control pulls Submit (or rebellion)
  - Blame pulls Sulk (or counter-attack)
  - Affirm pulls Disclose
  - Emancipate pulls Separate
For each stimulus-response sequence between the parties:
  - predicted_response: what SASB complementarity theory predicts
  - actual_response: what was actually observed
  - match: complementary / anti-complementary / partial
  - significance: what the match/mismatch reveals about the relationship dynamic
Output: list of {{stimulus_party, stimulus_cluster, predicted_response, actual_response, match, significance}}

RULES:
- Code ONLY what is visible in the text. Do not infer unstated thoughts.
- Use EXACT framework terminology — not paraphrased approximations.
- If evidence is insufficient for a dimension, return null for that dimension, not a guess.
- Treat each date block independently when multiple dates are provided.
- Brief exchanges (<3 messages) should have most dimensions as null — do not over-interpret sparse data.
- Return ONLY valid JSON. No markdown, no explanation.

OUTPUT FORMAT (strict JSON):
{{
  "dates": {{
    "YYYY-MM-DD": {{
      "sasb_position": {{
        "party_a": {{"dominant_cluster": "Protect", "surface": "other", "secondary_cluster": null, "affiliation_valence": "positive", "interdependence_valence": "enmeshed"}},
        "party_b": {{"dominant_cluster": "Disclose", "surface": "self", "secondary_cluster": null, "affiliation_valence": "positive", "interdependence_valence": "differentiated"}}
      }},
      "polyvagal_state": {{
        "party_a": {{"state": "ventral_vagal", "indicators": ["responsive", "cooperative tone"]}},
        "party_b": {{"state": "ventral_vagal", "indicators": ["warm greeting", "flexible scheduling"]}}
      }},
      "cognitive_patterns": [],
      "cbca_markers": {{"party_a": [], "party_b": []}},
      "defense_cascade": {{
        "party_a": {{"current_level": "none_detected", "dominant_mechanism": null, "pressure_direction": "not_applicable", "predicted_next": null}},
        "party_b": {{"current_level": "none_detected", "dominant_mechanism": null, "pressure_direction": "not_applicable", "predicted_next": null}}
      }},
      "discourse_markers": {{
        "party_a": {{"hedging_examples": [], "certainty_examples": [], "epistemic_stance": "balanced", "distancing_language": null}},
        "party_b": {{"hedging_examples": [], "certainty_examples": [], "epistemic_stance": "balanced", "distancing_language": null}}
      }},
      "complementarity": []
    }}
  }}
}}"""


SYSTEM_PROMPT = build_system_prompt()


def build_prompt_for_group(date_group):
    """Build prompt for a group of dates."""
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

    return "\n".join(lines), total_msgs


MAX_RETRIES = 10


def call_ollama(system_prompt, user_prompt, msg_count=0):
    """Call the configured inference endpoint via generate API with exponential backoff."""
    timeout_seconds = max(900, 900 + 3 * max(0, msg_count - 30))

    payload = json.dumps({
        "model": MODEL,
        "prompt": user_prompt,
        "system": system_prompt,
        "stream": False,
        "format": "json",
        "options": {
            "temperature": 0.1,
            "num_predict": 2000,
            "num_ctx": NUM_CTX,
        },
    }).encode("utf-8")

    response_text = ""
    for attempt in range(MAX_RETRIES + 1):
        backoff = min(120, 5 * (2 ** attempt))  # 5, 10, 20, 40, 80, 120...
        try:
            req = urllib.request.Request(
                ENDPOINT,
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                result = json.loads(resp.read().decode("utf-8"))
                response_text = result.get("response", "")
                parsed = json.loads(response_text)
                # Validate: reject empty or stub responses
                has_content = parsed.get("dates") or any(
                    k in parsed for k in ("sasb_position", "polyvagal_state", "defense_cascade")
                )
                if not has_content:
                    if attempt < MAX_RETRIES:
                        log(f"    ... empty response on attempt {attempt+1}, retrying")
                        time.sleep(backoff)
                        continue
                    return {"error": "Model returned empty/stub JSON", "raw": response_text[:500]}
                return parsed

        except json.JSONDecodeError as e:
            if attempt < MAX_RETRIES:
                time.sleep(backoff)
                continue
            return {"error": f"JSON parse failed: {str(e)}", "raw": response_text[:500]}
        except urllib.error.HTTPError as e:
            if e.code in (503, 429) and attempt < MAX_RETRIES:
                log(f"    ... {e.code} on attempt {attempt+1}, backoff {backoff}s")
                time.sleep(backoff)
                continue
            if attempt < MAX_RETRIES:
                time.sleep(backoff)
                continue
            return {"error": f"HTTP {e.code}: {str(e)}"}
        except urllib.error.URLError as e:
            if attempt < MAX_RETRIES:
                time.sleep(backoff)
                continue
            return {"error": f"Connection failed: {str(e)}"}
        except Exception as e:
            if attempt < MAX_RETRIES:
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


def build_date_groups(remaining_dates):
    """Bundle sparse dates with neighbors."""
    date_info = []
    for d in remaining_dates:
        msgs = load_messages(d)
        date_info.append((d, msgs, len(msgs)))

    groups = []
    i = 0
    while i < len(date_info):
        d, msgs, count = date_info[i]
        if count > SPARSE_THRESHOLD:
            groups.append([(d, msgs)])
            i += 1
        else:
            bundle = [(d, msgs)]
            bundle_count = count
            j = i + 1
            while j < len(date_info) and date_info[j][2] <= SPARSE_THRESHOLD and bundle_count + date_info[j][2] <= 15:
                bundle.append((date_info[j][0], date_info[j][1]))
                bundle_count += date_info[j][2]
                j += 1
            if len(bundle) == 1 and bundle_count <= 2 and j < len(date_info) and date_info[j][2] > SPARSE_THRESHOLD:
                bundle.append((date_info[j][0], date_info[j][1]))
                j += 1
            groups.append(bundle)
            i = j

    return groups


def process_group(group, group_idx, total_groups, progress):
    """Process one date group."""
    dates_in_group = [d for d, _ in group]
    prompt, msg_count = build_prompt_for_group(group)

    if msg_count == 0:
        for d, _ in group:
            events_file = ORGANIZED / d / "events.json"
            events = {}
            if events_file.exists():
                with open(events_file, "r", encoding="utf-8") as f:
                    events = json.load(f)
            events["pass2"] = {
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
    result = call_ollama(SYSTEM_PROMPT, prompt, msg_count=msg_count)
    inference_time = time.time() - t0

    if "error" in result:
        with progress_lock:
            for d in dates_in_group:
                progress["failed_dates"].append({"date": d, "error": result["error"]})
        with log_lock:
            with open(FAILURE_LOG, "a", encoding="utf-8") as fl:
                fl.write(f"{datetime.now().isoformat()} | {','.join(dates_in_group)} | msgs={msg_count} | {result['error']}\n")
        log(f"  [{group_idx}/{total_groups}] {','.join(dates_in_group)}: FAIL ({msg_count} msgs, {inference_time:.0f}s) - {result['error'][:80]}")
        return False

    # Extract per-date results
    date_results = result.get("dates", {})
    if not date_results and len(dates_in_group) == 1:
        # Model may have returned flat structure — wrap it
        # But only if it has actual analysis keys, not just metadata
        if any(k in result for k in ("sasb_position", "polyvagal_state", "defense_cascade")):
            date_results = {dates_in_group[0]: result}
        else:
            # Truly empty — treat as failure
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
        d_result["model"] = MODEL
        d_result["inference_seconds"] = round(inference_time, 1)
        d_result["group_dates"] = dates_in_group if len(dates_in_group) > 1 else None

        events["pass2"] = d_result
        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(events, f, indent=2, ensure_ascii=False)

        with progress_lock:
            progress["completed_dates"].append(d)

    log(f"  [{group_idx}/{total_groups}] {','.join(dates_in_group)}: OK ({msg_count} msgs, {inference_time:.0f}s)")
    return True


def main():
    log("=" * 60)
    log("Pass 2 — Interpretive Analysis")
    log(f"Endpoint: {ENDPOINT}")
    log(f"Model: {MODEL}")
    log(f"Workers: {WORKERS}")
    log("=" * 60)

    if not _ENDPOINT:
        log("FATAL: No endpoint configured!")
        return

    # Verify endpoint connectivity
    log("Checking inference endpoint...")
    try:
        tags_url = ENDPOINT.rsplit("/api/", 1)[0] + "/api/tags" if "/api/" in ENDPOINT else ENDPOINT
        req = urllib.request.Request(tags_url)
        with urllib.request.urlopen(req, timeout=10) as resp:
            tags = json.loads(resp.read().decode("utf-8"))
            models = [m["name"] for m in tags.get("models", [])]
            has_model = any(MODEL.split(":")[0] in m for m in models) if MODEL else False
            log(f"  Endpoint OK, {len(models)} models, target model: {'yes' if has_model else 'NO'}")
    except Exception as e:
        log(f"  WARNING: Endpoint unreachable: {e}")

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
            if "pass2" in edata:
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

    groups = build_date_groups(remaining)
    log(f"Date groups formed: {len(groups)} (from {len(remaining)} dates)")
    save_progress(progress)

    start_time = time.time()
    success_count = 0
    fail_count = 0
    failed_groups = []

    def run_groups(group_list, pass_label=""):
        nonlocal success_count, fail_count
        with ThreadPoolExecutor(max_workers=WORKERS) as executor:
            futures = {}
            for gi, group in enumerate(group_list, 1):
                future = executor.submit(process_group, group, gi, len(group_list), progress)
                futures[future] = (gi, group)

            for future in as_completed(futures):
                gi, group = futures[future]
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

                if (success_count + fail_count) % 10 == 0:
                    save_progress(progress)

    run_groups(groups)

    # Retry failed groups up to 2 more times
    for retry_round in range(1, 3):
        if not failed_groups:
            break
        retry_list = failed_groups[:]
        failed_groups.clear()
        fail_count = 0
        log(f"\n--- Retry round {retry_round}: {len(retry_list)} groups ---")
        time.sleep(30)
        run_groups(retry_list, pass_label=f"[R{retry_round}] ")

    progress["completed_at"] = datetime.now().isoformat()
    save_progress(progress)

    elapsed = time.time() - start_time
    log(f"\nDone! Processed {success_count} groups in {elapsed/60:.1f} minutes")
    log(f"Failed: {fail_count}")
    log(f"Total dates completed: {len(progress['completed_dates'])}")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        with open(RUN_LOG, "a", encoding="utf-8") as f:
            f.write(f"FATAL: {e}\n")
        raise
