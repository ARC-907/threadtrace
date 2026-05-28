# -*- coding: utf-8 -*-
r"""Pass 4 — Relational Event Coding (Multi-Backend)

The fourth and final enrichment pass of the ThreadTrace pipeline. Performs
per-message relational event coding of a two-party message transcript across
7 rubrics, using every available inference resource.

Capability-based tiering (responsibility follows capability):
  Tier 1 (cloud):  cloud API backends — largest dates first, no limits
  Tier 2 (local):  configured local/remote inference endpoints — sized by
                   each endpoint's context ceiling

All inference endpoints, models, worker counts and context ceilings come from
the config layer (`llm_endpoints()`); the cloud API key comes from the
environment (`llm_api_key()`).

Rubrics (default ALL_RUBRICS):
  1. bid_response          — Gottman bid-response coding per exchange
  2. emotion_granular      — 11-point valence + arousal + dominance
  3. topic_thread          — topic label + thread ID per message
  4. demand_withdraw       — demand-withdraw microstructure per exchange
  5. four_horsemen         — Gottman's Four Horsemen per message
  6. metacommunication     — meta-talk detection per message

Opt-in rubric (not in default ALL_RUBRICS, define DIMENSION ships in this file):
  - attachment_activation  — attachment system state per message. Calibrated
    for relational/clinical analysis; not appropriate for transactional
    business correspondence. Add to ALL_RUBRICS if needed.

Usage:
  python pass4_relational.py              # Full run, all backends
  python pass4_relational.py --pilot 10   # Pilot batch (N dates)
  python pass4_relational.py --status     # Show progress
  python pass4_relational.py --local-only # Configured endpoints only, no cloud
  python pass4_relational.py --cloud-only # Cloud backends only
"""
import argparse
import json
import re
import ssl
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from threading import Event, Lock, Thread

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import (corpus_root, party_name, relationship_context,
                     llm_endpoints, llm_api_key, llm_config)

# ── Paths ─────────────────────────────────────────────────────────────────
ORGANIZED = corpus_root()
PROGRESS_FILE = ORGANIZED / "_pass4_progress.json"
FAILURE_LOG = ORGANIZED / "_pass4_failures.log"
RUN_LOG = ORGANIZED / "_pass4_run.log"
METRICS_LOG = ORGANIZED / "_pass4_metrics.log"

# ── Constants ─────────────────────────────────────────────────────────────
PASS_KEY = "pass4"
MIN_RUBRICS = 4          # Minimum rubrics to accept a result
# attachment_activation is available as a rubric (see DIMENSIONS below) but is
# off by default — the rubric is calibrated for relational/clinical analysis
# and is not appropriate for transactional business correspondence. Add it back
# to ALL_RUBRICS if your use case (e.g. dyadic/attachment research) needs it.
ALL_RUBRICS = [
    "bid_response", "emotion_granular",
    "topic_thread", "demand_withdraw", "four_horsemen", "metacommunication",
]
MAX_RETRIES = 5
WINDOW_SIZE = 200        # Max messages per inference window
DEFAULT_NUM_CTX = 16384  # Fallback context when an endpoint omits max_ctx

SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

log_lock = Lock()
progress_lock = Lock()
stats_lock = Lock()


def _resolve_endpoints():
    """Build the per-endpoint config dicts this pass needs.

    The config layer provides {name, url, model, workers, max_ctx}. This pass
    uses the /api/generate endpoint shape, a context ceiling, and a per-date
    message cap derived from that ceiling.
    """
    resolved = []
    for ep in llm_endpoints():
        url = ep.get("url", "")
        if url.endswith("/api/chat"):
            url = url[:-len("/api/chat")] + "/api/generate"
        max_ctx = ep.get("max_ctx", DEFAULT_NUM_CTX)
        # Rough heuristic: ~300 ctx tokens per coded message at this rubric depth.
        max_msgs = max(15, max_ctx // 300)
        resolved.append({
            "name": ep.get("name", "endpoint"),
            "url": url,
            "model": ep.get("model", ""),
            "workers": ep.get("workers", 1),
            "num_ctx": max_ctx,
            "max_msgs": max_msgs,
        })
    return resolved


LOCAL_ENDPOINTS = _resolve_endpoints()


def log(msg):
    line = f"{datetime.now().strftime('%H:%M:%S')} | {msg}"
    with log_lock:
        print(line, flush=True)
        try:
            with open(RUN_LOG, "a", encoding="utf-8") as f:
                f.write(line + "\n")
        except Exception:
            pass


def log_metric(date, backend, msgs, rubrics, seconds, status):
    """Append a CSV metric line."""
    line = f"{datetime.now().isoformat()},{date},{backend},{msgs},{rubrics},{seconds:.1f},{status}"
    with log_lock:
        try:
            with open(METRICS_LOG, "a", encoding="utf-8") as f:
                f.write(line + "\n")
        except Exception:
            pass


# ── JSON Repair ───────────────────────────────────────────────────────────
def repair_json(text):
    """Attempt to parse + repair malformed JSON from LLM output."""
    if not text or not text.strip():
        return None

    # Strip markdown fences
    text = re.sub(r'^```(?:json)?\s*', '', text.strip())
    text = re.sub(r'\s*```$', '', text.strip())

    # Direct parse
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass

    # Remove JS comments
    text = re.sub(r'//[^\n]*', '', text)
    text = re.sub(r'/\*.*?\*/', '', text, flags=re.DOTALL)

    # Remove trailing commas
    text = re.sub(r',\s*([}\]])', r'\1', text)

    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass

    # Fix unquoted keys
    text = re.sub(r'(?<=[\{,\n])\s*(\w+)\s*:', r' "\1":', text)

    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass

    # Balance braces/brackets (truncated output)
    open_b = text.count('{') - text.count('}')
    open_k = text.count('[') - text.count(']')
    if open_b > 0 or open_k > 0:
        for trim_point in [',', '"', '}', ']']:
            idx = text.rfind(trim_point)
            if idx > 0:
                candidate = text[:idx + 1]
                candidate += ']' * max(0, candidate.count('[') - candidate.count(']'))
                candidate += '}' * max(0, candidate.count('{') - candidate.count('}'))
                candidate = re.sub(r',\s*([}\]])', r'\1', candidate)
                try:
                    return json.loads(candidate)
                except json.JSONDecodeError:
                    continue

    return None


# ── System Prompt ─────────────────────────────────────────────────────────
def build_system_prompt():
    """Build the Pass 4 system prompt with party names and relationship
    framing injected from the config layer at runtime."""
    party_a = party_name("counterparty")
    party_b = party_name("primary")
    return rf"""You are a behavioral analyst performing per-message relational event coding on a text message conversation between two people. You produce structured clinical-grade codings grounded in established relationship science theory. You do NOT soften findings, balance analyses, or editorialize. You code the observed behavioral evidence.

CONTEXT: Text messages between:
- Party B ("{party_b}") — messages marked "{party_b} →"
- Party A ("{party_a}") — messages marked "← {party_a}"
{relationship_context()}

CODE EACH MESSAGE for these 7 dimensions:

1. BID-RESPONSE (per speaker-transition pair)
For each exchange where the speaker changes, code:
  - bid_type: emotional / practical / attention / play / humor / none
  - response_type: turn_toward / turn_away / turn_against
A "bid" is any attempt to connect. The response is how the other party reacts.
Only code exchanges where a clear bid+response pair exists.

2. EMOTION_GRANULAR (per message)
For each message:
  - valence: integer from -5 (intensely negative) to +5 (intensely positive). 0 = neutral.
  - arousal: low / medium / high
  - dominance: submissive / neutral / dominant

3. ATTACHMENT_ACTIVATION (per message)
For each message, identify attachment system state:
  - state: secure_base / hyperactivating / deactivating / disorganized / not_activated
  - indicators: list of evidence keywords (e.g., ["reassurance_seeking", "proximity_bid"])
Only code messages where attachment system is clearly activated. Use "not_activated" for neutral messages.

4. TOPIC_THREAD (per message)
For each message assign:
  - topic: one of: logistics / decisions / deliverables / escalation / plans / conflict / status / meta / health / finance / external_events / other
  - thread_id: integer (1, 2, 3...) grouping messages in the same conversational sub-thread. Increment when topic shifts.

5. DEMAND_WITHDRAW (per speaker-transition pair)
For each exchange where the speaker changes, code each party's role:
  - pattern: demand / withdraw / engage / deflect / stonewall / pursue / accommodate
  - counter_pattern: the other party's response pattern
Only code exchanges showing clear demand-withdraw dynamics. Skip purely cooperative exchanges.

6. FOUR_HORSEMEN (per message)
Check each message for Gottman's Four Horsemen:
  - marker: criticism / contempt / defensiveness / stonewalling
  - evidence_quote: exact short quote from the message
Only code messages where a horseman is clearly present. Most messages should have NONE.

7. METACOMMUNICATION (per message)
Is the message about the conversation/relationship itself?
  - is_meta: true / false
  - meta_type (if true): process_comment / rule_invocation / relationship_definition / boundary_setting / accusation / reflection
Most messages are NOT metacommunication (is_meta: false). Only code the meta_type when is_meta is true.

RULES:
- Code ONLY what is visible in the text. Do not infer unstated thoughts.
- Use EXACT terminology from the rubric definitions above.
- Brief exchanges (<3 messages): most dimensions should have few entries. Do NOT over-interpret sparse data.
- For bid_response and demand_withdraw: only code exchanges where speaker changes (pairs).
- For four_horsemen: be conservative. Most messages lack horsemen. Code only clear instances.
- Return ONLY valid JSON. No markdown, no commentary, no explanation outside the JSON.

OUTPUT FORMAT (strict JSON):
{{
  "messages_coded": 15,
  "bid_response": [
    {{"bid_index": 0, "bid_speaker": "party_b", "bid_type": "emotional", "response_index": 1, "response_speaker": "party_a", "response_type": "turn_toward"}}
  ],
  "emotion_granular": [
    {{"msg_index": 0, "speaker": "party_a", "valence": 2, "arousal": "low", "dominance": "neutral"}}
  ],
  "attachment_activation": [
    {{"msg_index": 3, "speaker": "party_b", "state": "hyperactivating", "indicators": ["reassurance_seeking"]}}
  ],
  "topic_thread": [
    {{"msg_index": 0, "speaker": "party_a", "topic": "logistics", "thread_id": 1}}
  ],
  "demand_withdraw": [
    {{"stimulus_index": 5, "stimulus_speaker": "party_b", "pattern": "pursue", "response_index": 6, "response_speaker": "party_a", "counter_pattern": "withdraw"}}
  ],
  "four_horsemen": [
    {{"msg_index": 8, "speaker": "party_b", "marker": "defensiveness", "evidence_quote": "I already said I was sorry"}}
  ],
  "metacommunication": [
    {{"msg_index": 12, "speaker": "party_a", "is_meta": true, "meta_type": "boundary_setting"}}
  ]
}}"""


SYSTEM_PROMPT = build_system_prompt()


# ── Message Loading & Prompt Building ─────────────────────────────────────
def load_messages(date):
    """Load messages for a date from messages.json."""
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


def filter_substantive(messages):
    """Filter to substantive messages (remove reactions, empty)."""
    out = []
    for m in messages:
        body = m.get("body", "")
        if m.get("direction") not in ("from", "to"):
            continue
        if body and any(body.startswith(p) for p in
                        ("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned")):
            continue
        out.append(m)
    return out


def build_user_prompt(date, messages):
    """Build the user prompt for a single date's messages."""
    substantive = filter_substantive(messages)
    if not substantive:
        return "", 0

    label_to = f"{party_name('primary')} →"
    label_from = f"← {party_name('counterparty')}"
    lines = [f"=== {date} ({len(substantive)} messages) ==="]
    for idx, m in enumerate(substantive):
        direction = label_to if m.get("direction") == "to" else label_from
        time_str = m.get("time", "??:??")
        body = m.get("body", "")
        msg_type = m.get("type", "text")
        if msg_type == "attachment":
            body = f"[{body}]" if body else "[attachment]"
        lines.append(f"  [{idx}] [{time_str}] {direction}: {body}")
    lines.append("")

    return "\n".join(lines), len(substantive)


def build_windowed_prompts(date, messages):
    """For large conversations (>WINDOW_SIZE), split into overlapping windows."""
    substantive = filter_substantive(messages)
    if not substantive:
        return []

    if len(substantive) <= WINDOW_SIZE:
        prompt, count = build_user_prompt(date, messages)
        return [(prompt, count, 0, len(substantive))]

    # Split into windows with 20-message overlap
    label_to = f"{party_name('primary')} →"
    label_from = f"← {party_name('counterparty')}"
    windows = []
    overlap = 20
    start = 0
    while start < len(substantive):
        end = min(start + WINDOW_SIZE, len(substantive))
        window_msgs = substantive[start:end]

        lines = [f"=== {date} (messages {start}-{end-1} of {len(substantive)}) ==="]
        for idx, m in enumerate(window_msgs):
            global_idx = start + idx
            direction = label_to if m.get("direction") == "to" else label_from
            time_str = m.get("time", "??:??")
            body = m.get("body", "")
            msg_type = m.get("type", "text")
            if msg_type == "attachment":
                body = f"[{body}]" if body else "[attachment]"
            lines.append(f"  [{global_idx}] [{time_str}] {direction}: {body}")
        lines.append("")

        windows.append(("\n".join(lines), len(window_msgs), start, end))
        if end >= len(substantive):
            break
        start = end - overlap

    return windows


# ── Result Validation ─────────────────────────────────────────────────────
def count_rubrics(result):
    """Count how many of the 7 rubrics are present and non-empty."""
    count = 0
    for r in ALL_RUBRICS:
        val = result.get(r)
        if val is not None:
            if isinstance(val, list):
                count += 1  # Even empty lists count as "present"
            elif isinstance(val, dict):
                count += 1
    return count


def validate_result(result):
    """Check if result has minimum required rubrics."""
    if not result or "error" in result:
        return False
    return count_rubrics(result) >= MIN_RUBRICS


def merge_window_results(window_results):
    """Merge results from multiple windows into one result."""
    merged = {"messages_coded": 0}
    for rubric in ALL_RUBRICS:
        merged[rubric] = []

    for result, start_idx, end_idx in window_results:
        mc = result.get("messages_coded", 0)
        merged["messages_coded"] += mc

        for rubric in ALL_RUBRICS:
            items = result.get(rubric, [])
            if isinstance(items, list):
                merged[rubric].extend(items)

    # Deduplicate by msg_index for per-message rubrics
    for rubric in ["emotion_granular", "attachment_activation", "topic_thread",
                    "four_horsemen", "metacommunication"]:
        seen = set()
        deduped = []
        for item in merged.get(rubric, []):
            key = item.get("msg_index", id(item))
            if key not in seen:
                seen.add(key)
                deduped.append(item)
        merged[rubric] = deduped

    return merged


# ── Backend: Ollama generate API (config-driven endpoint) ─────────────────
def call_ollama_endpoint(user_prompt, endpoint_cfg, msg_count=0):
    """Call an Ollama-compatible endpoint with retry + exponential backoff.
    endpoint_cfg is a dict from LOCAL_ENDPOINTS (url, model, num_ctx, name)."""
    label = endpoint_cfg["name"]
    timeout_seconds = max(600, 600 + 4 * max(0, msg_count - 30))

    payload = json.dumps({
        "model": endpoint_cfg["model"],
        "prompt": user_prompt,
        "system": SYSTEM_PROMPT,
        "stream": False,
        "format": "json",
        "options": {
            "temperature": 0.1,
            "num_predict": 8192,
            "num_ctx": endpoint_cfg["num_ctx"],
        },
    }).encode("utf-8")

    for attempt in range(MAX_RETRIES + 1):
        backoff = min(120, 5 * (2 ** attempt))
        try:
            req = urllib.request.Request(
                endpoint_cfg["url"], data=payload,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                result = json.loads(resp.read().decode("utf-8"))
                response_text = result.get("response", "")

                parsed = repair_json(response_text)
                if parsed and validate_result(parsed):
                    return parsed

                if attempt < MAX_RETRIES:
                    log(f"    ... {label}: weak response on attempt {attempt+1}, retrying")
                    time.sleep(backoff)
                    continue

                return {"error": f"{label} returned insufficient rubrics",
                        "raw": response_text[:500]}

        except json.JSONDecodeError as e:
            if attempt < MAX_RETRIES:
                time.sleep(backoff)
                continue
            return {"error": f"JSON parse failed: {e}"}
        except urllib.error.HTTPError as e:
            if e.code in (503, 429) and attempt < MAX_RETRIES:
                log(f"    ... {label}: HTTP {e.code}, backoff {backoff}s")
                time.sleep(backoff)
                continue
            return {"error": f"HTTP {e.code}"}
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            if attempt < MAX_RETRIES:
                log(f"    ... {label}: connection error, backoff {backoff}s")
                time.sleep(backoff)
                continue
            return {"error": f"Connection failed: {e}"}
        except Exception as e:
            if attempt < MAX_RETRIES:
                time.sleep(backoff)
                continue
            return {"error": f"Unexpected: {e}"}

    return {"error": f"All retries exhausted ({label})"}


def make_endpoint_caller(endpoint_cfg):
    """Return a backend-call closure bound to one configured endpoint."""
    def _call(user_prompt, msg_count=0):
        return call_ollama_endpoint(user_prompt, endpoint_cfg, msg_count=msg_count)
    return _call


# ── Backend: Gemini ───────────────────────────────────────────────────────
class GeminiBackend:
    """Gemini Flash with rate limiting and round-robin recovery."""

    def __init__(self, api_key, model="gemini-2.5-flash"):
        self.api_key = api_key
        self.model = model
        self.endpoint = f"https://generativelanguage.googleapis.com/v1beta/models/{self.model}:generateContent"
        self.name = "gemini"
        self._lock = Lock()
        self._call_times = []          # Timestamps of recent calls
        self._rpm = 14                 # Conservative RPM
        self._consecutive_errors = 0
        self._cooldown_until = 0       # Timestamp when cooldown ends
        self._total_calls = 0
        self._total_success = 0
        self._total_rate_limited = 0

    def _rate_gate(self):
        """Block until RPM budget allows another call."""
        with self._lock:
            now = time.time()
            if now < self._cooldown_until:
                wait = self._cooldown_until - now
                log(f"    [gemini] cooldown {wait:.0f}s remaining")
                time.sleep(wait)
                now = time.time()
            # Prune old timestamps
            window = 60.0
            self._call_times = [t for t in self._call_times if now - t < window]
            if len(self._call_times) >= self._rpm:
                oldest = self._call_times[0]
                wait = window - (now - oldest) + 1.0
                if wait > 0:
                    time.sleep(wait)
            self._call_times.append(time.time())

    def call(self, user_prompt, msg_count=0):
        """Call Gemini API. Returns parsed JSON or {"error": ...}."""
        self._rate_gate()

        url = f"{self.endpoint}?key={self.api_key}"
        payload = json.dumps({
            "contents": [
                {"role": "user", "parts": [{"text": user_prompt}]}
            ],
            "systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
            "generationConfig": {
                "temperature": 0.1,
                "responseMimeType": "application/json",
                "maxOutputTokens": 32768,
            },
        }).encode("utf-8")

        for attempt in range(3):
            backoff = min(120, 10 * (2 ** attempt))
            try:
                req = urllib.request.Request(url, data=payload,
                                             headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, context=SSL_CTX,
                                            timeout=max(300, 10 * msg_count)) as resp:
                    result = json.loads(resp.read().decode("utf-8"))
                    candidates = result.get("candidates", [])
                    if not candidates:
                        return {"error": "No candidates in Gemini response"}

                    finish = candidates[0].get("finishReason", "")
                    if finish == "SAFETY":
                        return {"error": "Gemini safety filter blocked"}

                    text = candidates[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                    if not text:
                        return {"error": "Empty Gemini response"}

                    parsed = repair_json(text)
                    if parsed and validate_result(parsed):
                        with self._lock:
                            self._consecutive_errors = 0
                            self._total_success += 1
                            self._total_calls += 1
                        return parsed

                    if attempt < 2:
                        time.sleep(backoff)
                        continue
                    return {"error": "Gemini returned insufficient rubrics",
                            "raw": text[:500]}

            except urllib.error.HTTPError as e:
                body = ""
                try:
                    body = e.read().decode("utf-8", errors="replace")[:500]
                except Exception:
                    pass
                if e.code == 429:
                    with self._lock:
                        self._total_rate_limited += 1
                        self._consecutive_errors += 1
                        # Exponential cooldown: 60, 120, 300, 600s
                        cooldown = min(600, 60 * (2 ** min(self._consecutive_errors, 4)))
                        self._cooldown_until = time.time() + cooldown
                    log(f"    [gemini] 429 rate limited, cooldown {cooldown}s")
                    if attempt < 2:
                        time.sleep(cooldown)
                        continue
                    return {"error": "rate_limited", "code": 429}
                if e.code in (500, 503) and attempt < 2:
                    time.sleep(backoff)
                    continue
                return {"error": f"HTTP {e.code}: {body[:200]}"}

            except (urllib.error.URLError, TimeoutError, OSError) as e:
                if attempt < 2:
                    time.sleep(backoff)
                    continue
                return {"error": f"Connection: {e}"}
            except Exception as e:
                if attempt < 2:
                    time.sleep(backoff)
                    continue
                return {"error": f"Unexpected: {e}"}
            finally:
                with self._lock:
                    self._total_calls += 1

        return {"error": "All Gemini retries exhausted"}

    @property
    def available(self):
        with self._lock:
            return time.time() >= self._cooldown_until

    @property
    def stats_str(self):
        with self._lock:
            return (f"gemini: {self._total_success}/{self._total_calls} ok, "
                    f"{self._total_rate_limited} rate-limited")


# ── Backend: OpenAI-compatible cloud chat API ─────────────────────────────
class OpenAICompatBackend:
    """Hosted models behind an OpenAI-compatible /chat/completions API."""

    def __init__(self, api_key, model, label, endpoint):
        self.api_key = api_key
        self.model = model
        self.name = label
        self.endpoint = endpoint
        self._lock = Lock()
        self._call_times = []
        self._rpm = 20
        self._total_calls = 0
        self._total_success = 0

    def _rate_gate(self):
        with self._lock:
            now = time.time()
            self._call_times = [t for t in self._call_times if now - t < 60]
            if len(self._call_times) >= self._rpm:
                oldest = self._call_times[0]
                wait = 60 - (now - oldest) + 1.0
                if wait > 0:
                    time.sleep(wait)
            self._call_times.append(time.time())

    def call(self, user_prompt, msg_count=0):
        """Call the cloud chat API. Returns parsed JSON or error dict."""
        self._rate_gate()

        payload = json.dumps({
            "model": self.model,
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
            "max_tokens": 16384,
            "stream": False,
            "temperature": 0.1,
        }).encode("utf-8")

        for attempt in range(3):
            backoff = min(60, 10 * (2 ** attempt))
            try:
                req = urllib.request.Request(
                    self.endpoint, data=payload,
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": f"Bearer {self.api_key}",
                    },
                )
                with urllib.request.urlopen(req, context=SSL_CTX, timeout=300) as resp:
                    result = json.loads(resp.read().decode("utf-8"))
                    choices = result.get("choices", [])
                    if not choices:
                        return {"error": f"No choices from {self.name}"}

                    text = choices[0].get("message", {}).get("content", "")
                    if not text:
                        return {"error": f"Empty response from {self.name}"}

                    parsed = repair_json(text)
                    if parsed and validate_result(parsed):
                        with self._lock:
                            self._total_success += 1
                            self._total_calls += 1
                        return parsed

                    if attempt < 2:
                        time.sleep(backoff)
                        continue
                    return {"error": f"{self.name} returned insufficient rubrics",
                            "raw": text[:500]}

            except urllib.error.HTTPError as e:
                if e.code in (429, 503) and attempt < 2:
                    time.sleep(backoff * 3)
                    continue
                return {"error": f"HTTP {e.code} from {self.name}"}
            except (urllib.error.URLError, TimeoutError, OSError) as e:
                if attempt < 2:
                    time.sleep(backoff)
                    continue
                return {"error": f"Connection to {self.name}: {e}"}
            except Exception as e:
                if attempt < 2:
                    time.sleep(backoff)
                    continue
                return {"error": f"Unexpected from {self.name}: {e}"}
            finally:
                with self._lock:
                    self._total_calls += 1

        return {"error": f"All retries exhausted ({self.name})"}

    @property
    def stats_str(self):
        with self._lock:
            return f"{self.name}: {self._total_success}/{self._total_calls} ok"


# ── Progress & Completion ─────────────────────────────────────────────────
def load_progress():
    if PROGRESS_FILE.exists():
        with open(PROGRESS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {
        "completed_dates": [],
        "failed_dates": [],
        "started_at": datetime.now().isoformat(),
        "backends_used": [],
    }


def save_progress(progress):
    with progress_lock:
        with open(PROGRESS_FILE, "w", encoding="utf-8") as f:
            json.dump(progress, f, indent=2)


def is_completed(date):
    """Check if a date already has Pass 4 data."""
    ef = ORGANIZED / date / "events.json"
    if not ef.exists():
        return False
    try:
        data = json.loads(ef.read_text(encoding="utf-8"))
        p4 = data.get(PASS_KEY)
        if not p4:
            return False
        if p4.get("status") == "skipped":
            return True
        return count_rubrics(p4) >= MIN_RUBRICS
    except Exception:
        return False


def write_result(date, result, backend_name, inference_seconds):
    """Write Pass 4 result to events.json."""
    ef = ORGANIZED / date / "events.json"
    events = {}
    if ef.exists():
        try:
            events = json.loads(ef.read_text(encoding="utf-8"))
        except Exception:
            events = {}

    # Don't clobber a better existing result
    existing = events.get(PASS_KEY)
    if existing and existing.get("status") != "skipped":
        old_count = count_rubrics(existing)
        new_count = count_rubrics(result)
        if old_count >= new_count:
            return False

    result["scored_at"] = datetime.now().isoformat()
    result["model"] = backend_name
    result["inference_seconds"] = round(inference_seconds, 1)

    events[PASS_KEY] = result
    ef.write_text(json.dumps(events, indent=2, ensure_ascii=False), encoding="utf-8")
    return True


# ── Orchestrator ──────────────────────────────────────────────────────────
class Pass4Engine:
    """Multi-backend orchestration engine.

    Capability-based tiering (responsibility follows capability):
    1. Cloud backends: prefer largest dates first, no limits.
    2. Configured inference endpoints: claim dates within their context cap;
       endpoints with larger context caps help across the whole queue.

    Shared work queue — any backend can claim any uncompleted date.
    Results are written atomically; first valid result wins.
    """

    def __init__(self, use_local=True, use_cloud=True, pilot=0):
        self.use_local = use_local
        self.use_cloud = use_cloud
        self.pilot = pilot

        self.cloud_backends = []
        self.local_endpoints = []   # resolved + probed endpoint dicts
        self._work_queue = []      # [(date, msg_count)]
        self._queue_lock = Lock()
        self._claimed = set()       # Dates claimed by any worker
        self._completed_set = set() # Dates verified complete
        self._in_flight = set()
        self._in_flight_lock = Lock()
        self._stop = Event()

        self.stats = {
            "total": 0,
            "completed": 0,
            "failed": 0,
            "skipped": 0,
            "by_backend": {},
            "start_time": time.time(),
        }

        self.progress = load_progress()

    def init_backends(self):
        """Initialize all available backends."""
        backends_active = []

        # Configured inference endpoints (probe each for model availability)
        if self.use_local:
            for ep in LOCAL_ENDPOINTS:
                base = ep["url"].rsplit("/api/", 1)[0] if "/api/" in ep["url"] else ep["url"]
                try:
                    req = urllib.request.Request(f"{base}/api/tags")
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        data = json.loads(resp.read().decode("utf-8"))
                        models = [m["name"] for m in data.get("models", [])]
                        target = ep["model"]
                        if not target or target in models or any(
                                target.split(":")[0] in m for m in models):
                            self.local_endpoints.append(ep)
                            backends_active.append(ep["name"])
                            log(f"  {ep['name']}: ONLINE, model available "
                                f"(ctx={ep['num_ctx']}, max_msgs={ep['max_msgs']})")
                        else:
                            log(f"  {ep['name']}: ONLINE but model '{target}' missing "
                                f"(has: {', '.join(models)})")
                except Exception as e:
                    log(f"  {ep['name']}: OFFLINE ({e})")

        if self.use_cloud:
            api_key = llm_api_key()
            cloud_cfg = llm_config().get("cloud", {})
            if api_key:
                # Gemini-style backend
                gemini_model = cloud_cfg.get("gemini_model", "gemini-2.5-flash")
                if cloud_cfg.get("use_gemini", True):
                    self.cloud_backends.append(GeminiBackend(api_key, gemini_model))
                    backends_active.append(f"gemini ({gemini_model})")
                # OpenAI-compatible hosted models
                for entry in cloud_cfg.get("openai_compat", []):
                    self.cloud_backends.append(OpenAICompatBackend(
                        api_key,
                        entry.get("model", ""),
                        entry.get("label", "cloud"),
                        entry.get("endpoint", ""),
                    ))
                    backends_active.append(entry.get("label", "cloud"))
            else:
                log("WARNING: No LLM API key in environment — cloud backends disabled")

        log(f"Backends active: {', '.join(backends_active) if backends_active else '(none)'}")
        self.progress["backends_used"] = backends_active
        return len(backends_active) > 0

    def build_work_queue(self):
        """Build sorted work queue: smallest first so tiering works.

        Cloud iterates from the END (largest first).
        Smaller-context endpoints iterate from the START (smallest first).
        """
        dates = sorted([d.name for d in ORGANIZED.iterdir()
                        if d.is_dir() and len(d.name) == 10 and d.name[4] == "-"
                        and not d.name.startswith("_")])

        # Sync progress with actual file state
        completed_set = set(self.progress["completed_dates"])
        for d in dates:
            if d not in completed_set and is_completed(d):
                completed_set.add(d)
                self.progress["completed_dates"].append(d)

        remaining = []
        for d in dates:
            if d in completed_set:
                continue
            msgs = load_messages(d)
            sub = filter_substantive(msgs)
            remaining.append((d, len(sub)))

        # Sort by message count (smallest first) for fast early wins
        remaining.sort(key=lambda x: x[1])

        if self.pilot > 0:
            # For pilot: mix of small (3), medium (4), and large (3) dates
            if len(remaining) >= self.pilot:
                n = self.pilot
                small = remaining[:n // 3]
                mid_start = len(remaining) // 2 - n // 6
                medium = remaining[mid_start:mid_start + n // 3]
                large = remaining[-(n - len(small) - len(medium)):]
                remaining = small + medium + large
            else:
                remaining = remaining[:self.pilot]
            log(f"PILOT MODE: {len(remaining)} dates selected")
            for d, mc in remaining:
                log(f"  {d}: {mc} messages")

        self._work_queue = remaining
        self.stats["total"] = len(remaining)
        log(f"Work queue: {len(remaining)} dates "
            f"(already completed: {len(completed_set)})")
        return len(remaining) > 0

    def _claim_next(self, max_msgs=None, min_msgs=None, prefer_large=False):
        """Thread-safe: claim next uncompleted date.

        Args:
            max_msgs: If set, only claim dates with <= this many messages.
            min_msgs: If set, only claim dates with >= this many messages.
                      When no dates match min_msgs, falls back to any unclaimed.
            prefer_large: If True, iterate queue in reverse (largest first).
                          Dates above/below limits are SKIPPED without consuming
                          them, so other workers can still claim them.
        """
        with self._queue_lock:
            items = list(enumerate(self._work_queue))
            if prefer_large:
                items = list(reversed(items))
            # First pass: respect min_msgs preference
            for i, (date, msg_count) in items:
                if date in self._claimed:
                    continue
                if date in self._completed_set:
                    continue
                if is_completed(date):
                    self._completed_set.add(date)
                    with stats_lock:
                        self.stats["skipped"] += 1
                    continue
                if max_msgs is not None and msg_count > max_msgs:
                    continue
                if min_msgs is not None and msg_count < min_msgs:
                    continue
                # Claim it
                self._claimed.add(date)
                with self._in_flight_lock:
                    self._in_flight.add(date)
                return date, msg_count
            # Fallback: if min_msgs was set and nothing matched, try without it
            # (responsibility follows capability — capable backends help everywhere)
            if min_msgs is not None:
                for i, (date, msg_count) in items:
                    if date in self._claimed or date in self._completed_set:
                        continue
                    if is_completed(date):
                        self._completed_set.add(date)
                        continue
                    if max_msgs is not None and msg_count > max_msgs:
                        continue
                    self._claimed.add(date)
                    with self._in_flight_lock:
                        self._in_flight.add(date)
                    return date, msg_count
        return None

    def _release(self, date):
        with self._in_flight_lock:
            self._in_flight.discard(date)

    def _process_date(self, date, msg_count, backend_call, backend_name):
        """Process a single date with a given backend."""
        if msg_count == 0:
            # Skip dates with no substantive messages
            ef = ORGANIZED / date / "events.json"
            events = {}
            if ef.exists():
                try:
                    events = json.loads(ef.read_text(encoding="utf-8"))
                except Exception:
                    pass
            events[PASS_KEY] = {
                "status": "skipped",
                "reason": "no_substantive_messages",
                "scored_at": datetime.now().isoformat(),
            }
            ef.write_text(json.dumps(events, indent=2, ensure_ascii=False), encoding="utf-8")
            with progress_lock:
                self.progress["completed_dates"].append(date)
            with stats_lock:
                self.stats["completed"] += 1
                self.stats["skipped"] += 1
            return True

        # Build prompts (possibly windowed for large dates)
        messages = load_messages(date)
        windows = build_windowed_prompts(date, messages)
        if not windows:
            return self._process_date(date, 0, backend_call, backend_name)

        t0 = time.time()

        if len(windows) == 1:
            # Single window — straightforward
            prompt, count, _, _ = windows[0]
            result = backend_call(prompt, msg_count=count)
            inference_time = time.time() - t0

            if not result or "error" in result:
                err = result.get("error", "unknown") if result else "null response"
                log_metric(date, backend_name, msg_count, 0, inference_time, f"FAIL:{err[:50]}")
                return False

            rubrics = count_rubrics(result)
            wrote = write_result(date, result, backend_name, inference_time)
            if wrote:
                with progress_lock:
                    self.progress["completed_dates"].append(date)
                with stats_lock:
                    self.stats["completed"] += 1
                    self.stats["by_backend"][backend_name] = \
                        self.stats["by_backend"].get(backend_name, 0) + 1
                log_metric(date, backend_name, msg_count, rubrics, inference_time, "OK")
                return True
            else:
                log_metric(date, backend_name, msg_count, rubrics, inference_time, "SKIP_EXISTS")
                return True
        else:
            # Multi-window: process each window and merge
            window_results = []
            for prompt, count, start_idx, end_idx in windows:
                result = backend_call(prompt, msg_count=count)
                if result and "error" not in result:
                    window_results.append((result, start_idx, end_idx))
                else:
                    log(f"    {date}: window {start_idx}-{end_idx} failed, skipping window")

            if not window_results:
                inference_time = time.time() - t0
                log_metric(date, backend_name, msg_count, 0, inference_time, "FAIL:all_windows")
                return False

            merged = merge_window_results(window_results)
            inference_time = time.time() - t0
            rubrics = count_rubrics(merged)

            if rubrics < MIN_RUBRICS:
                log_metric(date, backend_name, msg_count, rubrics, inference_time,
                           f"FAIL:merged_insufficient_{rubrics}")
                return False

            wrote = write_result(date, merged, backend_name, inference_time)
            if wrote:
                with progress_lock:
                    self.progress["completed_dates"].append(date)
                with stats_lock:
                    self.stats["completed"] += 1
                    self.stats["by_backend"][backend_name] = \
                        self.stats["by_backend"].get(backend_name, 0) + 1
                log_metric(date, backend_name, msg_count, rubrics, inference_time,
                           f"OK:merged_{len(window_results)}_windows")
                return True
            return True

    def _endpoint_worker(self, endpoint_cfg):
        """Worker thread for one configured inference endpoint.

        Claims dates within the endpoint's context cap (max_msgs)."""
        name = endpoint_cfg["name"]
        max_msgs = endpoint_cfg["max_msgs"]
        backend_call = make_endpoint_caller(endpoint_cfg)
        while not self._stop.is_set():
            item = self._claim_next(max_msgs=max_msgs)
            if item is None:
                time.sleep(5)
                with self._queue_lock:
                    eligible = [d for d, mc in self._work_queue
                                if d not in self._claimed and d not in self._completed_set
                                and mc <= max_msgs]
                if not eligible:
                    log(f"  [{name}] No more eligible dates — worker exiting")
                    break
                continue
            date, msg_count = item
            try:
                completed = len(self.progress["completed_dates"])
                total = self.stats["total"]
                pct = (completed / total * 100) if total else 0
                log(f"  [{name}] {date} ({msg_count} msgs) "
                    f"[{completed}/{total} = {pct:.1f}%]")

                ok = self._process_date(date, msg_count, backend_call, name)
                if not ok:
                    with progress_lock:
                        self.progress["failed_dates"].append({
                            "date": date, "backend": name})
                    with stats_lock:
                        self.stats["failed"] += 1
                    log(f"  [{name}] {date}: FAILED")
                    with log_lock:
                        with open(FAILURE_LOG, "a", encoding="utf-8") as f:
                            f.write(f"{datetime.now().isoformat()} | {date} | {name} | "
                                    f"msgs={msg_count}\n")
            except Exception as e:
                log(f"  [{name}] {date}: EXCEPTION {e}")
                with stats_lock:
                    self.stats["failed"] += 1
            finally:
                self._release(date)
                if (self.stats["completed"] + self.stats["failed"]) % 5 == 0:
                    save_progress(self.progress)

    def _cloud_worker(self, backend):
        """Worker thread for a cloud backend — handles LARGEST dates first."""
        while not self._stop.is_set():
            # Cloud gets the hardest dates: prefer large, no upper limit
            item = self._claim_next(min_msgs=30, prefer_large=True)
            if item is None:
                # No eligible dates left — wait a bit then check again
                # (other workers may still be processing large dates)
                time.sleep(5)
                # Check if ALL work is done
                with self._queue_lock:
                    unclaimed = [d for d, mc in self._work_queue
                                 if d not in self._claimed and d not in self._completed_set]
                if not unclaimed:
                    break
                continue
            date, msg_count = item

            try:
                completed = len(self.progress["completed_dates"])
                total = self.stats["total"]
                pct = (completed / total * 100) if total else 0
                log(f"  [{backend.name}] {date} ({msg_count} msgs) "
                    f"[{completed}/{total} = {pct:.1f}%]")

                ok = self._process_date(date, msg_count, backend.call, backend.name)
                if not ok:
                    with progress_lock:
                        self.progress["failed_dates"].append({
                            "date": date, "backend": backend.name})
                    with stats_lock:
                        self.stats["failed"] += 1
                    log(f"  [{backend.name}] {date}: FAILED")
                    with log_lock:
                        with open(FAILURE_LOG, "a", encoding="utf-8") as f:
                            f.write(f"{datetime.now().isoformat()} | {date} | "
                                    f"{backend.name} | msgs={msg_count}\n")
            except Exception as e:
                log(f"  [{backend.name}] {date}: EXCEPTION {e}")
                with stats_lock:
                    self.stats["failed"] += 1
            finally:
                self._release(date)
                if (self.stats["completed"] + self.stats["failed"]) % 5 == 0:
                    save_progress(self.progress)

    def _warm_up_endpoint(self, endpoint_cfg):
        """Send a tiny warm-up request so the model is loaded before the run."""
        log(f"Warming up {endpoint_cfg['name']}...")
        try:
            warmup_payload = json.dumps({
                "model": endpoint_cfg["model"],
                "prompt": "say ok",
                "stream": False,
                "options": {"num_predict": 1},
            }).encode("utf-8")
            req = urllib.request.Request(
                endpoint_cfg["url"], data=warmup_payload,
                headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=180)
            log(f"  {endpoint_cfg['name']} loaded and ready")
        except Exception as e:
            log(f"  WARNING: {endpoint_cfg['name']} warmup failed: {e}")

    def run(self):
        """Execute the full Pass 4 run."""
        log("=" * 70)
        log("PASS 4 — RELATIONAL EVENT CODING")
        log(f"Started: {datetime.now().isoformat()}")
        log(f"Rubrics: {', '.join(ALL_RUBRICS)}")
        log(f"Min rubrics for acceptance: {MIN_RUBRICS}")
        log(f"Window size: {WINDOW_SIZE} messages")
        if self.pilot:
            log(f"MODE: PILOT ({self.pilot} dates)")
        else:
            log("MODE: FULL PRODUCTION RUN")
        log("=" * 70)

        # Initialize backends
        if not self.init_backends():
            log("FATAL: No backends available")
            return False

        # Build work queue
        if not self.build_work_queue():
            log("All dates already completed!")
            return True

        # Warm up configured endpoints
        for ep in self.local_endpoints:
            self._warm_up_endpoint(ep)

        # Launch threads
        threads = []

        # One worker per configured endpoint
        for ep in self.local_endpoints:
            for i in range(ep["workers"]):
                t = Thread(target=self._endpoint_worker, args=(ep,),
                           name=f"{ep['name']}-{i}", daemon=True)
                t.start()
                threads.append(t)
                log(f"  Started worker {i} for {ep['name']}")

        # Cloud workers (one thread per backend) — largest dates first
        if self.use_cloud:
            for backend in self.cloud_backends:
                t = Thread(target=self._cloud_worker,
                           args=(backend,), name=backend.name, daemon=True)
                t.start()
                threads.append(t)
                log(f"  Started cloud worker: {backend.name}")

        log(f"\n  Total workers: {len(threads)}")
        log(f"  Processing {self.stats['total']} dates...\n")

        # Monitor loop
        last_report = time.time()
        try:
            while any(t.is_alive() for t in threads):
                time.sleep(5)
                now = time.time()
                # Progress report every 60 seconds
                if now - last_report >= 60:
                    elapsed = now - self.stats["start_time"]
                    completed = self.stats["completed"]
                    failed = self.stats["failed"]
                    total = self.stats["total"]
                    rate = completed / (elapsed / 3600) if elapsed > 0 else 0
                    remaining = total - completed - failed
                    eta_hrs = remaining / rate if rate > 0 else 0

                    log(f"  PROGRESS: {completed}/{total} done ({completed/total*100:.1f}%), "
                        f"{failed} failed, {rate:.0f}/hr, "
                        f"ETA: {eta_hrs:.1f}h")

                    # Per-backend breakdown
                    for bname, bcount in self.stats["by_backend"].items():
                        log(f"    {bname}: {bcount} dates")

                    # Cloud backend stats
                    for b in self.cloud_backends:
                        log(f"    {b.stats_str}")

                    last_report = now
                    save_progress(self.progress)

        except KeyboardInterrupt:
            log("\nINTERRUPT: Stopping gracefully...")
            self._stop.set()
            for t in threads:
                t.join(timeout=30)

        # Wait for all threads to finish
        for t in threads:
            t.join(timeout=60)

        # Final report
        elapsed = time.time() - self.stats["start_time"]
        self.progress["completed_at"] = datetime.now().isoformat()
        self.progress["elapsed_seconds"] = round(elapsed, 1)
        save_progress(self.progress)

        log("\n" + "=" * 70)
        log("PASS 4 COMPLETE")
        log(f"  Total dates: {self.stats['total']}")
        log(f"  Completed:   {self.stats['completed']}")
        log(f"  Failed:      {self.stats['failed']}")
        log(f"  Skipped:     {self.stats['skipped']}")
        log(f"  Elapsed:     {elapsed/60:.1f} min ({elapsed/3600:.1f} hr)")
        rate = self.stats['completed'] / (elapsed / 3600) if elapsed > 60 else 0
        log(f"  Rate:        {rate:.0f} dates/hr")
        log("  Backends:")
        for bname, bcount in self.stats["by_backend"].items():
            log(f"    {bname}: {bcount}")
        log("=" * 70)

        # Handle failures: retry pass
        if self.stats["failed"] > 0:
            log(f"\n{self.stats['failed']} dates failed — scheduling retry...")
            failed_dates = [f["date"] for f in self.progress["failed_dates"]
                            if not is_completed(f["date"])]
            if failed_dates:
                log(f"  {len(failed_dates)} dates still need processing")
                # Reset queue for retries
                self.progress["failed_dates"] = []
                self._work_queue = [(d, len(filter_substantive(load_messages(d))))
                                     for d in failed_dates]
                self.stats["total"] = len(self._work_queue)
                self.stats["completed"] = 0
                self.stats["failed"] = 0
                self.stats["skipped"] = 0
                self.stats["by_backend"] = {}
                self.stats["start_time"] = time.time()

                log("  Starting retry pass...")
                threads = []
                self._stop.clear()

                for ep in self.local_endpoints:
                    for i in range(ep["workers"]):
                        t = Thread(target=self._endpoint_worker, args=(ep,),
                                   name=f"retry-{ep['name']}-{i}", daemon=True)
                        t.start()
                        threads.append(t)
                if self.use_cloud:
                    for backend in self.cloud_backends:
                        t = Thread(target=self._cloud_worker, args=(backend,),
                                   name=f"retry-{backend.name}", daemon=True)
                        t.start()
                        threads.append(t)

                for t in threads:
                    t.join(timeout=600)

                save_progress(self.progress)
                log(f"  Retry complete: {self.stats['completed']} recovered, "
                    f"{self.stats['failed']} still failing")

        return self.stats["failed"] == 0


# ── Status Display ────────────────────────────────────────────────────────
def show_status():
    """Display current Pass 4 progress."""
    dates = sorted([d.name for d in ORGANIZED.iterdir()
                    if d.is_dir() and len(d.name) == 10 and d.name[4] == "-"
                    and not d.name.startswith("_")])

    completed = 0
    skipped = 0
    total_rubrics = 0
    backend_counts = {}
    total_msgs_coded = 0

    for d in dates:
        ef = ORGANIZED / d / "events.json"
        if not ef.exists():
            continue
        try:
            data = json.loads(ef.read_text(encoding="utf-8"))
            p4 = data.get(PASS_KEY)
            if not p4:
                continue
            if p4.get("status") == "skipped":
                skipped += 1
                completed += 1
                continue
            rc = count_rubrics(p4)
            if rc >= MIN_RUBRICS:
                completed += 1
                total_rubrics += rc
                backend = p4.get("model", "unknown")
                backend_counts[backend] = backend_counts.get(backend, 0) + 1
                total_msgs_coded += p4.get("messages_coded", 0)
        except Exception:
            pass

    prog = load_progress()
    failed = len(prog.get("failed_dates", []))

    print("=" * 50)
    print("PASS 4 — STATUS")
    print("=" * 50)
    print(f"Total dates:       {len(dates)}")
    if dates:
        print(f"Completed:         {completed} ({completed/len(dates)*100:.1f}%)")
    else:
        print(f"Completed:         {completed}")
    print(f"  (skipped):       {skipped}")
    print(f"Failed:            {failed}")
    print(f"Remaining:         {len(dates) - completed}")
    if completed - skipped > 0:
        print(f"Avg rubrics/date:  {total_rubrics / (completed - skipped):.1f}")
        print(f"Msgs coded:        {total_msgs_coded:,}")
    print("\nBy backend:")
    for b, c in sorted(backend_counts.items()):
        print(f"  {b}: {c}")

    if prog.get("started_at"):
        print(f"\nStarted: {prog['started_at']}")
    if prog.get("completed_at"):
        print(f"Finished: {prog['completed_at']}")
    if prog.get("elapsed_seconds"):
        e = prog["elapsed_seconds"]
        print(f"Elapsed: {e/60:.1f} min ({e/3600:.1f} hr)")


# ── Entry Point ───────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Pass 4 — Relational Event Coding")
    parser.add_argument("--pilot", type=int, default=0,
                        help="Run pilot batch of N dates (mix of sizes)")
    parser.add_argument("--status", action="store_true",
                        help="Show progress and exit")
    parser.add_argument("--local-only", action="store_true",
                        help="Use configured inference endpoints only, no cloud")
    parser.add_argument("--cloud-only", action="store_true",
                        help="Use cloud backends only, no configured endpoints")
    args = parser.parse_args()

    if args.status:
        show_status()
        return

    engine = Pass4Engine(
        use_local=not args.cloud_only,
        use_cloud=not args.local_only,
        pilot=args.pilot,
    )

    success = engine.run()
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log(f"FATAL: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
