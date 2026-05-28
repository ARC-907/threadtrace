#!/usr/bin/env python3
"""
Multi-backend re-enrichment stage for Passes 1-3.
Uses a cloud LLM (Gemini Flash 2.5) + OpenRouter (Claude/Gemini) concurrently
via threading.

Priority order: Pass 2 -> Pass 3 -> Pass 1.

Usage:
    python reenrich_multi.py                    # Run all passes
    python reenrich_multi.py --pass 2           # Run Pass 2 only
    python reenrich_multi.py --pass 2 --limit 5 # Pilot run
    python reenrich_multi.py --pass 2 --dry-run # Show scope only
"""

import json
import os
import queue
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root, party_name, relationship_context, llm_api_key

# ── Paths ──────────────────────────────────────────────────────────────────
ORGANIZED = corpus_root()
LOG_DIR = Path(__file__).resolve().parents[1] / "logs"
LOG_DIR.mkdir(exist_ok=True)

SSL_CTX = ssl.create_default_context()
MAX_RETRIES = 3

# ── Thread-safe logging ───────────────────────────────────────────────────
_log_lock = threading.Lock()
_log_file = None

def log(msg):
    ts = datetime.now().strftime("%H:%M:%S")
    line = f"[{ts}] {msg}"
    with _log_lock:
        print(line, flush=True)
        if _log_file:
            _log_file.write(line + "\n")
            _log_file.flush()


# ═══════════════════════════════════════════════════════════════════════════
# System Prompts — UNCHANGED from production scripts
# ═══════════════════════════════════════════════════════════════════════════

PASS1_SYSTEM_PROMPT = r"""You are a behavioral research coder applying established clinical frameworks to text message transcripts. You apply coding rubrics literally, producing structured classifications. You do NOT soften, hedge, editorialize, or balance your codings. You code exactly what you observe.

__CONTEXT_BLOCK__

CODING RUBRICS:

1. SPEECH ACT CLASSIFICATION (per message)
For each substantive message, classify its primary illocutionary force:
- assertive: stating facts, reporting, describing ("I sent the email", "She's doing fine")
- directive: requesting, commanding, suggesting action ("Can you pick her up?", "Let me know")
- commissive: promising, committing, offering ("I'll handle it", "I can drop her off")
- expressive: thanking, apologizing, congratulating, complaining ("Thanks!", "I'm sorry", "That's frustrating")
- declarative: changing state by utterance ("We're done discussing this", "I'm blocking you")
Output: list of {msg_index, speaker, act_type}

2. GRICEAN MAXIM COMPLIANCE (per party, per date)
Score each party's adherence to cooperative communication principles:
- quantity: Provides expected amount of information. 0=systematic withholding, 3=fully informative
- quality: Assertions are supported/truthful. 0=unsupported claims, 3=well-supported
- relation: Addresses what was actually asked. 0=ignores/drifts, 3=directly responsive
- manner: Communication is clear and orderly. 0=strategically ambiguous, 3=clear and organized
Output: {party_a: {quantity, quality, relation, manner}, party_b: {quantity, quality, relation, manner}}

3. TOPIC SELECTIVITY (per stimulus from either party)
For each question or request from one party, classify the other's response:
- engaged: substantively addressed the topic
- acknowledged: brief acknowledgment without substance ("ok", "got it")
- deflected: redirected to different topic
- ignored: no response to that specific point
- not_applicable: no response was expected (pure statement)
Output: list of {stimulus_index, stimulus_speaker, response_type}

4. ADJACENCY PAIR TYPING
For each question-answer or request-response pair:
- preferred: expected/cooperative response (answer to question, acceptance of request)
- dispreferred: unexpected/non-cooperative (refusal, deflection, non-answer)
- insertion: response delayed by intervening sequence
- absent: no response at all
Output: list of {question_index, answer_index_or_null, pair_type}

5. DEFENSE MECHANISM TAGS (per party, per date)
Classify any observable defense mechanisms using the Vaillant hierarchy. Use EXACT mechanism names:
- Pathological: denial, distortion, delusional_projection
- Immature: projection, passive_aggression, acting_out, fantasy, splitting, somatization
- Neurotic: rationalization, intellectualization, displacement, dissociation, reaction_formation, repression
- Mature: sublimation, humor, suppression, anticipation, altruism
Only tag mechanisms with clear textual evidence. Provide the exact quote.
Output: {party_a: [{mechanism, level, evidence_quote}], party_b: [{mechanism, level, evidence_quote}]}

6. LINGUISTIC FEATURES (per party)
- pronoun_pattern: dominant pronoun usage (I-focused, we-focused, you-focused, they-focused)
- hedging_frequency: none / low / moderate / high (words like "maybe", "I think", "I guess", "perhaps", "kind of")
- certainty_markers: none / low / moderate / high (words like "definitely", "obviously", "clearly", "always", "never")
- register: casual / neutral / formal / shifting
- vocabulary_complexity: simple / moderate / complex
Output: {party_a: {...}, party_b: {...}}

RULES:
- Code ONLY what is visible in the text. Do not infer unstated intentions.
- Use EXACT mechanism names from the Vaillant hierarchy — "some defensiveness" is not a valid code.
- If a date has very few messages, code what is there. Do not pad.
- Treat each date block independently when multiple dates are provided.
- Return ONLY valid JSON. No markdown, no explanation.

OUTPUT FORMAT (strict JSON):
{
  "dates": {
    "YYYY-MM-DD": {
      "speech_acts": [{"msg_index": 0, "speaker": "party_a", "act_type": "assertive"}],
      "gricean_compliance": {
        "party_a": {"quantity": 2, "quality": 2, "relation": 3, "manner": 2},
        "party_b": {"quantity": 3, "quality": 3, "relation": 3, "manner": 3}
      },
      "topic_selectivity": [{"stimulus_index": 0, "stimulus_speaker": "party_b", "response_type": "engaged"}],
      "adjacency_pairs": [{"question_index": 0, "answer_index": 1, "pair_type": "preferred"}],
      "defense_mechanisms": {
        "party_a": [{"mechanism": "rationalization", "level": "neurotic", "evidence_quote": "exact quote"}],
        "party_b": []
      },
      "linguistic_features": {
        "party_a": {"pronoun_pattern": "I-focused", "hedging_frequency": "low", "certainty_markers": "none", "register": "casual", "vocabulary_complexity": "simple"},
        "party_b": {"pronoun_pattern": "I-focused", "hedging_frequency": "low", "certainty_markers": "none", "register": "casual", "vocabulary_complexity": "simple"}
      }
    }
  }
}"""

PASS2_SYSTEM_PROMPT = r"""You are an interpersonal behavior researcher applying clinical-grade analytical frameworks to text message transcripts between two people. You produce structured interpretive codings grounded in established theory. You do NOT soften findings, balance analyses between parties, or editorialize. You code the observed behavioral evidence.

__CONTEXT_BLOCK__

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
Output: {party_a: {dominant_cluster, surface, secondary_cluster, affiliation_valence, interdependence_valence}, party_b: {...}}

2. POLYVAGAL STATE (Porges' Polyvagal Theory, applied to text)
Infer autonomic nervous system state from communication patterns:
  - ventral_vagal: social engagement — cooperative, responsive, flexible, warm, open to bids
  - sympathetic: fight/flight — defensive, rapid/abbreviated, aggressive, urgency, blame
  - dorsal_vagal: shutdown — non-responsive, withdrawn, disengaged, flat affect, minimal
  - blended: showing features of multiple states (specify which)
For each party: {state, indicators: [list of specific textual cues]}
Output: {party_a: {state, indicators}, party_b: {state, indicators}}

3. COGNITIVE PATTERN INDICATORS (Behavioral Decision Theory)
Scan for evidence of:
  - anchoring: establishing numerical or positional reference points that constrain the other's response space
  - sunk_cost: continuing a strategy/position because of prior investment rather than current merit
  - prospect_theory: operating in gain frame (risk-averse) vs loss frame (risk-seeking); loss aversion markers
  - status_quo_manipulation: attempting to establish a contested position as default through repetition or delay
  - cognitive_load: syntactic simplification, register shifts, errors suggesting resource depletion
For each detected pattern: {pattern_type, party, evidence_quote, confidence: high/moderate/low}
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
Output: {party_a: [{marker_type, evidence_quote}], party_b: [{marker_type, evidence_quote}]}

5. DEFENSE CASCADE POSITION (Vaillant hierarchy under pressure)
Defense mechanisms typically degrade under sustained pressure along predictable paths:
  Mature → Neurotic → Immature → Pathological
Based on available evidence across the exchange:
  - current_level: mature / neurotic / immature / pathological / none_detected
  - dominant_mechanism: specific mechanism name
  - pressure_direction: escalating / stable / de-escalating / not_applicable
  - predicted_next: if pressure increases, what mechanism is predicted next?
For each party: {current_level, dominant_mechanism, pressure_direction, predicted_next}
Output: {party_a: {...}, party_b: {...}}

6. DISCOURSE MARKERS (Pragmatic Linguistics)
  - hedging_examples: specific hedging phrases used ("I think", "maybe", "I guess", "sort of")
  - certainty_examples: specific certainty phrases used ("obviously", "clearly", "always", "definitely")
  - epistemic_stance: tentative / balanced / assertive / shifting
  - distancing_language: any shift from personal to impersonal framing ("I" → "we" → "the situation")
For each party: {hedging_examples, certainty_examples, epistemic_stance, distancing_language}
Output: {party_a: {...}, party_b: {...}}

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
Output: list of {stimulus_party, stimulus_cluster, predicted_response, actual_response, match, significance}

RULES:
- Code ONLY what is visible in the text. Do not infer unstated thoughts.
- Use EXACT framework terminology — not paraphrased approximations.
- If evidence is insufficient for a dimension, return null for that dimension, not a guess.
- Treat each date block independently when multiple dates are provided.
- Brief exchanges (<3 messages) should have most dimensions as null — do not over-interpret sparse data.
- Return ONLY valid JSON. No markdown, no explanation.

OUTPUT FORMAT (strict JSON):
{
  "dates": {
    "YYYY-MM-DD": {
      "sasb_position": {
        "party_a": {"dominant_cluster": "Protect", "surface": "other", "secondary_cluster": null, "affiliation_valence": "positive", "interdependence_valence": "enmeshed"},
        "party_b": {"dominant_cluster": "Disclose", "surface": "self", "secondary_cluster": null, "affiliation_valence": "positive", "interdependence_valence": "differentiated"}
      },
      "polyvagal_state": {
        "party_a": {"state": "ventral_vagal", "indicators": ["responsive", "cooperative tone"]},
        "party_b": {"state": "ventral_vagal", "indicators": ["warm greeting", "flexible scheduling"]}
      },
      "cognitive_patterns": [],
      "cbca_markers": {"party_a": [], "party_b": []},
      "defense_cascade": {
        "party_a": {"current_level": "none_detected", "dominant_mechanism": null, "pressure_direction": "not_applicable", "predicted_next": null},
        "party_b": {"current_level": "none_detected", "dominant_mechanism": null, "pressure_direction": "not_applicable", "predicted_next": null}
      },
      "discourse_markers": {
        "party_a": {"hedging_examples": [], "certainty_examples": [], "epistemic_stance": "balanced", "distancing_language": null},
        "party_b": {"hedging_examples": [], "certainty_examples": [], "epistemic_stance": "balanced", "distancing_language": null}
      },
      "complementarity": []
    }
  }
}"""

PASS3_SYSTEM_PROMPT = r"""You are a behavioral dynamics coder. Analyze text message transcripts and produce structured JSON codings. Code ONLY what you observe. Return ONLY valid JSON.

__CONTEXT_BLOCK__

CODING RUBRICS:

1. MESSAGE VALENCE (per message)
Rate each substantive message's emotional valence:
  -2 = strongly negative (hostile, contemptuous, attacking)
  -1 = mildly negative (frustrated, critical, dismissive, cold)
   0 = neutral (informational, logistical, flat)
  +1 = mildly positive (warm, friendly, appreciative, cooperative)
  +2 = strongly positive (loving, enthusiastic, deeply supportive)
Output: list of {msg_index, speaker, valence}

2. REPAIR SEQUENCES
A repair occurs when negative affect is followed by an attempt to restore connection:
  - apology: explicit "I'm sorry", "my bad"
  - reassurance: "it's okay", "we'll figure it out", "I understand"
  - bid: reaching out after silence/conflict with a neutral or warm message
  - humor: using humor to defuse tension
For each detected repair: {initiator, type, trigger_index, repair_index, success: true/false}
Output: list (may be empty)

3. ESCALATION RUNS
An escalation is 2+ consecutive negative messages (valence -1 or -2) from the same or alternating speakers without positive interruption.
For each detected run: {start_index, end_index, length, speakers: [who participated], peak_valence: most negative value}
Output: list (may be empty)

4. TOPIC INITIATIVE
Who introduces new topics or changes subject? For each topic shift:
  {msg_index, speaker, topic_brief: "3-5 word topic description"}
Output: list

5. SESSION BOUNDARIES
If there is a gap of 30+ minutes between messages within this day, mark it as a session boundary:
  {boundary_after_index, gap_minutes}
Output: list (may be empty)

RULES:
- Code ONLY what is visible in the text.
- Attachment-only messages with no text get valence 0.
- If a day has very few messages, most lists will be short or empty. That is correct.
- Return ONLY valid JSON. No markdown, no explanation.

OUTPUT FORMAT:
{
  "valence": [{"msg_index": 0, "speaker": "party_a", "valence": 1}],
  "repairs": [],
  "escalations": [],
  "topic_initiatives": [{"msg_index": 0, "speaker": "party_b", "topic_brief": "schedule logistics"}],
  "session_boundaries": []
}"""


# ── Prompt context injection ───────────────────────────────────────────────
# The CONTEXT block names the two parties and their relationship. It is built
# at runtime from config so no party identity is hardcoded in the prompts.

def _context_block():
    """Build the CONTEXT block injected into each system prompt."""
    a = party_name("counterparty")
    b = party_name("primary")
    return (
        "CONTEXT: These are text messages between two parties:\n"
        f'- Party A ("{a}") -- messages marked with "<- {a}"\n'
        f'- Party B ("{b}") -- messages marked with "{b} ->"\n'
        f"Relationship context: {relationship_context()}."
    )


def resolve_prompt(template):
    """Substitute the runtime context block into a system-prompt template."""
    return template.replace("__CONTEXT_BLOCK__", _context_block())


# ── Pass Configuration ────────────────────────────────────────────────────

PASS_CONFIG = {
    1: {
        "key": "pass1",
        "system_prompt": resolve_prompt(PASS1_SYSTEM_PROMPT),
        "rubrics": ["speech_acts", "gricean_compliance", "topic_selectivity",
                     "adjacency_pairs", "defense_mechanisms", "linguistic_features"],
        "uses_dates_wrapper": True,
    },
    2: {
        "key": "pass2",
        "system_prompt": resolve_prompt(PASS2_SYSTEM_PROMPT),
        "rubrics": ["sasb_position", "polyvagal_state", "cognitive_patterns",
                     "cbca_markers", "defense_cascade", "discourse_markers", "complementarity"],
        "uses_dates_wrapper": True,
    },
    3: {
        "key": "pass3",
        "system_prompt": resolve_prompt(PASS3_SYSTEM_PROMPT),
        "rubrics": ["valence", "repairs", "escalations", "topic_initiatives", "session_boundaries"],
        "uses_dates_wrapper": False,
    },
}


# ── Message Loading ───────────────────────────────────────────────────────

REACTION_PREFIXES = ("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned")

def load_messages(date_dir):
    mf = date_dir / "messages.json"
    if not mf.exists():
        return []
    mdata = json.loads(mf.read_text(encoding="utf-8"))
    msgs = mdata.get("messages", mdata) if isinstance(mdata, dict) else mdata
    out = []
    for m in msgs:
        if m.get("direction") not in ("from", "to"):
            continue
        body = m.get("body", "")
        if body and any(body.startswith(p) for p in REACTION_PREFIXES):
            continue
        out.append(m)
    return out


def build_prompt(date, messages, pass_num):
    cfg = PASS_CONFIG[pass_num]
    label_to = f"{party_name('primary')} →"
    label_from = f"← {party_name('counterparty')}"
    lines = [f"=== {date} ({len(messages)} substantive messages) ==="]
    for idx, m in enumerate(messages):
        direction = label_to if m.get("direction") == "to" else label_from
        time_str = m.get("time", m.get("date", "??:??")[11:16] if m.get("date") else "??:??")
        body = m.get("body", "")
        msg_type = m.get("type", "text")
        if msg_type == "attachment":
            body = f"[{body}]" if body else "[attachment]"
        lines.append(f"  [{idx}] [{time_str}] {direction}: {body}")
    lines.append("")
    rubric_names = ", ".join(cfg["rubrics"])
    if cfg["uses_dates_wrapper"]:
        lines.append(f"Apply all {len(cfg['rubrics'])} coding rubrics ({rubric_names}) to the messages above.")
        lines.append(f'Return ONLY JSON: {{"dates": {{"{date}": {{...}}}}}}')
    else:
        lines.append(f"Apply all {len(cfg['rubrics'])} coding rubrics ({rubric_names}).")
        lines.append("Return ONLY JSON.")
    return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════════════════
# API Backends
# ═══════════════════════════════════════════════════════════════════════════

class GeminiBackend:
    """Gemini Flash 2.5 via direct API."""
    NAME = "gemini"
    RPM = 14

    def __init__(self, api_key):
        self.api_key = api_key
        self.endpoint = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={api_key}"
        self._call_times = []
        self._lock = threading.Lock()
        self.ok = 0
        self.fail = 0
        self.rate_limited = 0

    def _rate_gate(self):
        with self._lock:
            now = time.time()
            self._call_times = [t for t in self._call_times if now - t < 60]
            if len(self._call_times) >= self.RPM:
                wait = 60 - (now - self._call_times[0]) + 1.5
                self._lock.release()
                if wait > 0:
                    time.sleep(wait)
                self._lock.acquire()
            self._call_times.append(time.time())

    def call(self, system_prompt, user_prompt, msg_count=0):
        self._rate_gate()
        payload = json.dumps({
            "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "generationConfig": {
                "temperature": 0.1,
                "responseMimeType": "application/json",
                "maxOutputTokens": 32768,
            },
        }).encode("utf-8")

        for attempt in range(MAX_RETRIES):
            backoff = min(120, 10 * (2 ** attempt))
            try:
                req = urllib.request.Request(self.endpoint, data=payload, headers={"Content-Type": "application/json"})
                timeout = max(300, 10 * msg_count)
                with urllib.request.urlopen(req, context=SSL_CTX, timeout=timeout) as resp:
                    result = json.loads(resp.read().decode("utf-8"))
                cands = result.get("candidates", [])
                if not cands:
                    if attempt < MAX_RETRIES - 1:
                        time.sleep(backoff); continue
                    self.fail += 1; return None
                if cands[0].get("finishReason") == "SAFETY":
                    self.fail += 1; return None
                text = cands[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                parsed = _parse_json(text)
                if parsed is not None:
                    self.ok += 1; return parsed
                if attempt < MAX_RETRIES - 1:
                    time.sleep(backoff); continue
                self.fail += 1; return None
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    self.rate_limited += 1
                    cd = min(600, 60 * (2 ** min(attempt, 3)))
                    if attempt < MAX_RETRIES - 1:
                        time.sleep(cd); continue
                    self.fail += 1; return None
                if e.code in (500, 503) and attempt < MAX_RETRIES - 1:
                    time.sleep(backoff); continue
                self.fail += 1; return None
            except Exception:
                if attempt < MAX_RETRIES - 1:
                    time.sleep(backoff); continue
                self.fail += 1; return None
        self.fail += 1
        return None

    @property
    def tag(self):
        return "cloud:gemini/gemini-2.5-flash"


class OpenRouterBackend:
    """OpenRouter API — routes to Gemini Flash or Claude."""
    RPM = 15  # OpenRouter typical limit per key

    def __init__(self, api_key, name_suffix="1", model="google/gemini-2.5-flash"):
        self.api_key = api_key
        self.model = model
        self.NAME = f"openrouter-{name_suffix}"
        self.endpoint = "https://openrouter.ai/api/v1/chat/completions"
        self._call_times = []
        self._lock = threading.Lock()
        self.ok = 0
        self.fail = 0
        self.rate_limited = 0

    def _rate_gate(self):
        with self._lock:
            now = time.time()
            self._call_times = [t for t in self._call_times if now - t < 60]
            if len(self._call_times) >= self.RPM:
                wait = 60 - (now - self._call_times[0]) + 1.5
                self._lock.release()
                if wait > 0:
                    time.sleep(wait)
                self._lock.acquire()
            self._call_times.append(time.time())

    def call(self, system_prompt, user_prompt, msg_count=0):
        self._rate_gate()
        # NOTE: response_format: json_object causes intermittent 500 errors on
        # OpenRouter's Anthropic provider.  Removed — the system prompts already
        # instruct "Return ONLY valid JSON" and _parse_json strips ``` wrappers.
        payload = json.dumps({
            "model": self.model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.1,
            "max_tokens": 8192,  # Reduced from 32768 — 402 credit exhaustion at high max_tokens
        }).encode("utf-8")

        for attempt in range(MAX_RETRIES):
            backoff = min(120, 10 * (2 ** attempt))
            try:
                req = urllib.request.Request(
                    self.endpoint,
                    data=payload,
                    headers={
                        "Content-Type": "application/json",
                        "Authorization": f"Bearer {self.api_key}",
                        "HTTP-Referer": "https://threadtrace.local",
                        "X-Title": "ThreadTrace Re-enrichment",
                    },
                )
                timeout = max(300, 10 * msg_count)
                with urllib.request.urlopen(req, context=SSL_CTX, timeout=timeout) as resp:
                    result = json.loads(resp.read().decode("utf-8"))

                # OpenRouter error in body
                if "error" in result:
                    err_msg = result["error"].get("message", "")
                    err_code = result["error"].get("code", "")
                    log(f"    [{self.NAME}] API error: {err_code} — {err_msg[:120]}")
                    if "rate" in err_msg.lower() or "429" in str(err_code):
                        self.rate_limited += 1
                        if attempt < MAX_RETRIES - 1:
                            time.sleep(60); continue
                    if "credit" in err_msg.lower() or "402" in str(err_code):
                        self.fail += 1; return None
                    if attempt < MAX_RETRIES - 1:
                        time.sleep(backoff); continue
                    self.fail += 1; return None

                choices = result.get("choices", [])
                if not choices:
                    if attempt < MAX_RETRIES - 1:
                        time.sleep(backoff); continue
                    self.fail += 1; return None

                text = choices[0].get("message", {}).get("content", "")
                parsed = _parse_json(text)
                if parsed is not None:
                    self.ok += 1; return parsed
                if attempt < MAX_RETRIES - 1:
                    time.sleep(backoff); continue
                self.fail += 1; return None

            except urllib.error.HTTPError as e:
                body = ""
                try: body = e.read().decode()[:200]
                except: pass
                log(f"    [{self.NAME}] HTTP {e.code}: {body[:120]}")
                if e.code == 429:
                    self.rate_limited += 1
                    cd = min(600, 60 * (2 ** min(attempt, 3)))
                    if attempt < MAX_RETRIES - 1:
                        time.sleep(cd); continue
                    self.fail += 1; return None
                if e.code == 402:
                    self.fail += 1; return None
                if e.code in (500, 502, 503) and attempt < MAX_RETRIES - 1:
                    time.sleep(backoff); continue
                self.fail += 1; return None
            except Exception as exc:
                log(f"    [{self.NAME}] Exception: {type(exc).__name__}: {str(exc)[:100]}")
                if attempt < MAX_RETRIES - 1:
                    time.sleep(backoff); continue
                self.fail += 1; return None
        self.fail += 1
        return None

    @property
    def tag(self):
        return f"cloud:openrouter/{self.model}"


def _parse_json(text):
    if not text:
        return None
    text = text.strip()
    if text.startswith("```"):
        lines = text.split("\n")[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


# ═══════════════════════════════════════════════════════════════════════════
# Re-enrichment Engine (threaded)
# ═══════════════════════════════════════════════════════════════════════════

_write_lock = threading.Lock()

def get_dates_needing_reenrich(pass_num):
    cfg = PASS_CONFIG[pass_num]
    pass_key = cfg["key"]
    dates = []
    for d in sorted(ORGANIZED.iterdir()):
        if not d.is_dir() or d.name.startswith("_") or len(d.name) != 10:
            continue
        ef = d / "events.json"
        if not ef.exists():
            continue
        edata = json.loads(ef.read_text(encoding="utf-8"))
        pdata = edata.get(pass_key, {})
        if not pdata:
            continue
        model = str(pdata.get("model", ""))
        # Already cloud-sourced → skip
        if model.startswith("cloud:"):
            continue
        # Local model → needs re-enrichment
        if "7b" in model.lower() or "14b" in model.lower() or "qwen" in model.lower():
            dates.append(d.name)
    return dates


def extract_rubrics(parsed, date, pass_num):
    cfg = PASS_CONFIG[pass_num]
    if cfg["uses_dates_wrapper"]:
        if "dates" in parsed:
            inner = parsed["dates"]
            if isinstance(inner, dict):
                data = inner.get(date, list(inner.values())[0] if inner else {})
                return data
        if any(r in parsed for r in cfg["rubrics"]):
            return {r: parsed[r] for r in cfg["rubrics"] if r in parsed}
        return None
    else:
        if any(r in parsed for r in cfg["rubrics"]):
            return {r: parsed[r] for r in cfg["rubrics"] if r in parsed}
        return None


def validate_result(rubrics, pass_num):
    if rubrics is None:
        return False
    cfg = PASS_CONFIG[pass_num]
    found = sum(1 for r in cfg["rubrics"] if r in rubrics)
    return found >= len(cfg["rubrics"]) * 0.5


def worker(backend, work_queue, pass_num, counters):
    """Thread worker: pulls dates from queue, calls backend, writes results."""
    cfg = PASS_CONFIG[pass_num]
    pass_key = cfg["key"]
    backup_key = f"{pass_key}_local_original"

    while True:
        try:
            idx, total, date = work_queue.get_nowait()
        except queue.Empty:
            return

        date_dir = ORGANIZED / date
        msgs = load_messages(date_dir)
        if not msgs:
            log(f"  [{backend.NAME}] [{idx}/{total}] {date}: 0 msgs — skip")
            counters["skip"] += 1
            work_queue.task_done()
            continue

        prompt = build_prompt(date, msgs, pass_num)
        log(f"  [{backend.NAME}] [{idx}/{total}] {date}: {len(msgs)} msgs...")

        result = backend.call(cfg["system_prompt"], prompt, msg_count=len(msgs))
        if result is None:
            log(f"  [{backend.NAME}] [{idx}/{total}] {date}: FAILED — no response")
            counters["fail"] += 1
            work_queue.task_done()
            continue

        rubrics = extract_rubrics(result, date, pass_num)
        if not validate_result(rubrics, pass_num):
            log(f"  [{backend.NAME}] [{idx}/{total}] {date}: FAILED — bad rubrics")
            counters["fail"] += 1
            work_queue.task_done()
            continue

        # Write result (thread-safe)
        with _write_lock:
            ef = date_dir / "events.json"
            edata = json.loads(ef.read_text(encoding="utf-8"))

            # Don't overwrite if another thread already wrote cloud data
            current_model = str(edata.get(pass_key, {}).get("model", ""))
            if current_model.startswith("cloud:"):
                log(f"  [{backend.NAME}] [{idx}/{total}] {date}: already done (race)")
                counters["skip"] += 1
                work_queue.task_done()
                continue

            # Backup
            if pass_key in edata and backup_key not in edata:
                edata[backup_key] = edata[pass_key]

            new_pass = dict(rubrics)
            new_pass["model"] = backend.tag
            new_pass["scored_at"] = datetime.now().isoformat() + "_reenrich"
            if pass_num == 3:
                new_pass["endpoint"] = "cloud"
            edata[pass_key] = new_pass
            ef.write_text(json.dumps(edata, ensure_ascii=False, indent=2), encoding="utf-8")

        found = sum(1 for r in cfg["rubrics"] if r in rubrics)
        log(f"  [{backend.NAME}] [{idx}/{total}] {date}: OK {found}/{len(cfg['rubrics'])}")
        counters["ok"] += 1
        work_queue.task_done()


def reenrich_pass(pass_num, backends, limit=0, dry_run=False):
    cfg = PASS_CONFIG[pass_num]
    log(f"\n{'='*60}")
    log(f"Pass {pass_num} Re-enrichment — {cfg['key']}")
    log(f"  Backends: {', '.join(b.NAME for b in backends)}")
    log(f"{'='*60}")

    dates = get_dates_needing_reenrich(pass_num)
    log(f"Dates needing re-enrichment: {len(dates)}")

    if limit > 0:
        dates = dates[:limit]
        log(f"Limited to {limit} dates")

    if dry_run:
        log("DRY RUN — no API calls")
        for d in dates[:20]:
            log(f"  Would re-enrich: {d}")
        if len(dates) > 20:
            log(f"  ... and {len(dates) - 20} more")
        return 0, 0

    if not dates:
        log("Nothing to re-enrich!")
        return 0, 0

    # Build work queue
    wq = queue.Queue()
    for i, d in enumerate(dates):
        wq.put((i + 1, len(dates), d))

    counters = {"ok": 0, "fail": 0, "skip": 0}
    start = time.time()

    # Launch one thread per backend
    threads = []
    for backend in backends:
        t = threading.Thread(target=worker, args=(backend, wq, pass_num, counters), daemon=True)
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    elapsed = time.time() - start
    log(f"\nPass {pass_num} done: {counters['ok']} ok, {counters['fail']} fail, "
        f"{counters['skip']} skip in {elapsed:.0f}s")
    for b in backends:
        log(f"  {b.NAME}: {b.ok} ok, {b.fail} fail, {b.rate_limited} rate-limited")

    return counters["ok"], counters["fail"]


# ═══════════════════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════════════════

def main():
    args = sys.argv[1:]
    target_pass = None
    limit = 0
    dry_run = False

    i = 0
    while i < len(args):
        if args[i] == "--pass" and i + 1 < len(args):
            target_pass = int(args[i + 1]); i += 2
        elif args[i] == "--limit" and i + 1 < len(args):
            limit = int(args[i + 1]); i += 2
        elif args[i] == "--dry-run":
            dry_run = True; i += 1
        else:
            i += 1

    # Load keys from the environment (never from a file).
    # Primary key drives the direct cloud backend; an optional OpenRouter key
    # adds a second concurrent backend when present.
    primary_key = llm_api_key()
    router_key = os.environ.get("THREADTRACE_OPENROUTER_KEY", "").strip()

    # Build backends
    backends = []
    # Direct cloud backend (Gemini)
    if primary_key:
        backends.append(GeminiBackend(primary_key))

    # OpenRouter — second backend when an OpenRouter key is configured
    if router_key and router_key.startswith("sk-"):
        backends.append(OpenRouterBackend(router_key, name_suffix="1",
                                          model="anthropic/claude-sonnet-4.6"))

    if not backends:
        print("ERROR: No API keys available. Set the key env var(s) "
              "(see config llm.api_key_env; optional THREADTRACE_OPENROUTER_KEY).")
        sys.exit(1)

    # Logging
    global _log_file
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    plabel = f"pass{target_pass}" if target_pass else "all"
    log_path = LOG_DIR / f"reenrich_multi_{plabel}_{ts}.log"
    _log_file = open(log_path, "w", encoding="utf-8")

    log("Multi-backend re-enrichment started")
    log(f"  Target: Pass {target_pass or 'ALL (2→3→1)'}")
    log(f"  Backends: {len(backends)} — {', '.join(b.NAME for b in backends)}")
    log(f"  Limit: {limit or 'none'}")
    log(f"  Dry run: {dry_run}")
    log(f"  Log: {log_path}")

    passes = [target_pass] if target_pass else [2, 3, 1]
    total_ok = 0
    total_fail = 0

    for p in passes:
        s, f = reenrich_pass(p, backends, limit=limit, dry_run=dry_run)
        total_ok += s
        total_fail += f

    log(f"\n{'='*60}")
    log(f"ALL DONE: {total_ok} ok, {total_fail} fail")
    for b in backends:
        log(f"  {b.NAME}: {b.ok} ok, {b.fail} fail, {b.rate_limited} rl")
    log(f"{'='*60}")

    if _log_file:
        _log_file.close()


if __name__ == "__main__":
    main()
