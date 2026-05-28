# -*- coding: utf-8 -*-
"""ThreadTrace Atomic Enrichment Runner — Decomposed Dimensions

Pipeline orchestrator. Each rubric dimension is a separate, focused LLM call.
One question per call.

Architecture:
  - 25 atomic sub-tasks (6 from Pass1 + 7 from Pass2 + 5 from Pass3 + 7 from Pass4)
  - Each sub-task: 1 date x 1 dimension = 1 focused LLM call
  - Work queue: (date, dimension) pairs sorted smallest-message-count first
  - Thread pool across the inference endpoints returned by llm_endpoints()
  - Progress: per-date, per-dimension tracking in events.json
"""
import json
import re
import sys
import time
import traceback
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from threading import Lock

sys.path.insert(0, str(Path(__file__).resolve().parent))  # -> pipeline/
from _config import corpus_root, llm_endpoints

ORGANIZED = corpus_root()

# ── Inference Endpoint Configuration ─────────────────────────────────────
# Endpoints come from config (config/analysis-config.json). Each endpoint
# dict provides: name, url, model, workers, max_ctx. Endpoint-specific fields
# the runner needs but the config schema omits are derived at call time:
#   num_ctx     <- max_ctx
#   status_url  <- url with the /api/chat suffix stripped
#   num_predict <- a sensible default (see call_ollama)
ENDPOINTS = llm_endpoints()

# Fallback model name — used only when an endpoint dict omits its own "model".
# The authoritative model for each call is endpoint["model"]; this fallback is
# derived from the first configured endpoint so nothing is hardcoded.
MODEL = next((ep["model"] for ep in ENDPOINTS if ep.get("model")), "")

MAX_RETRIES = 5
PROGRESS_FILE = ORGANIZED / "_atomic_progress.json"
FAILURE_LOG = ORGANIZED / "_atomic_failures.log"

progress_lock = Lock()
log_lock = Lock()
stats_lock = Lock()

# ── Stats ─────────────────────────────────────────────────────────────────
stats = {"completed": 0, "failed": 0, "skipped": 0, "start_time": None}


# ── Dimension Definitions ────────────────────────────────────────────────
# Each dimension: (pass_key, dim_key, system_prompt, output_instructions)
# pass_key groups results under pass1/2/3/4 in events.json
# dim_key is the sub-key within that pass

DIMENSIONS = []

# ═══════════════════════════════════════════════════════════════════════════
# PASS 1 DIMENSIONS (6 atomic tasks)
# ═══════════════════════════════════════════════════════════════════════════

DIMENSIONS.append({
    "pass_key": "pass1",
    "dim_key": "speech_acts",
    "system_prompt": """You are a behavioral research coder. Given a day of text messages between party_a and party_b, classify each message's illocutionary speech act.

Categories: assertive, directive, commissive, expressive, declarative

Return ONLY valid JSON:
{"speech_acts": [{"msg_index": 0, "speaker": "party_b", "act_type": "assertive"}, ...]}

Rules:
- msg_index is 0-based position in the conversation
- speaker is "party_a" or "party_b" (lowercase)
- One entry per message
- Literal coding only — code what is said, not what is implied""",
})

DIMENSIONS.append({
    "pass_key": "pass1",
    "dim_key": "gricean_compliance",
    "system_prompt": """You are a behavioral research coder. Given a day of text messages between party_a and party_b, score each party's Gricean maxim compliance.

Score each maxim 0-3 for each party:
- quantity: appropriate amount of information (0=severely violates, 3=fully compliant)
- quality: truthfulness and evidence (0=severely violates, 3=fully compliant)
- relation: relevance to topic (0=severely violates, 3=fully compliant)
- manner: clarity and orderliness (0=severely violates, 3=fully compliant)

Return ONLY valid JSON:
{"gricean_compliance": {"party_a": {"quantity": 2, "quality": 2, "relation": 3, "manner": 2}, "party_b": {"quantity": 2, "quality": 3, "relation": 2, "manner": 2}}}

Rules:
- All scores are integers 0-3
- Score based on overall behavior across the day's messages
- If a party sent no messages, use null for their entry""",
})

DIMENSIONS.append({
    "pass_key": "pass1",
    "dim_key": "topic_selectivity",
    "system_prompt": """You are a behavioral research coder. Given a day of text messages between party_a and party_b, classify how each party responds to conversational stimuli.

For each message that introduces a topic or question, classify the other party's response:
- engaged: directly addresses the topic
- acknowledged: brief recognition without depth
- deflected: redirects to different topic
- ignored: no response to the stimulus
- not_applicable: not a stimulus requiring response

Return ONLY valid JSON:
{"topic_selectivity": [{"stimulus_index": 0, "stimulus_speaker": "party_b", "response_type": "engaged"}, ...]}

Rules:
- stimulus_index is the 0-based message index of the initiating message
- Only code messages that present a topic or question as stimuli
- Literal coding — code observable behavior only""",
})

DIMENSIONS.append({
    "pass_key": "pass1",
    "dim_key": "adjacency_pairs",
    "system_prompt": """You are a behavioral research coder. Given a day of text messages between party_a and party_b, identify question-response adjacency pairs.

Pair types:
- preferred: expected/cooperative response
- dispreferred: unexpected/uncooperative response
- insertion: intermediate sequence before answer
- absent: question received no response

Return ONLY valid JSON:
{"adjacency_pairs": [{"question_index": 0, "answer_index": 1, "pair_type": "preferred"}, ...]}

Rules:
- question_index and answer_index are 0-based message positions
- For absent responses, use answer_index: null
- Only code actual questions/requests, not rhetorical statements""",
})

DIMENSIONS.append({
    "pass_key": "pass1",
    "dim_key": "defense_mechanisms",
    "system_prompt": """You are a behavioral research coder. Given a day of text messages between party_a and party_b, identify defense mechanisms using the Vaillant hierarchy.

Levels and mechanisms (use EXACT names):
- pathological: denial, distortion, delusional_projection
- immature: acting_out, fantasy, idealization, passive_aggression, projection, somatization, splitting
- neurotic: displacement, dissociation, intellectualization, isolation_of_affect, rationalization, reaction_formation, regression, repression, undoing
- mature: altruism, anticipation, humor, sublimation, suppression

Return ONLY valid JSON:
{"defense_mechanisms": {"party_a": [{"mechanism": "rationalization", "level": "neurotic", "evidence_quote": "exact quote"}], "party_b": []}}

Rules:
- Use EXACT mechanism names from the list above
- evidence_quote must be a direct quote from the messages
- Empty array [] if no mechanisms detected for a party
- Only code clear, observable instances""",
})

DIMENSIONS.append({
    "pass_key": "pass1",
    "dim_key": "linguistic_features",
    "system_prompt": """You are a behavioral research coder. Given a day of text messages between party_a and party_b, analyze linguistic features for each party.

Assess:
- pronoun_pattern: "I-focused", "we-focused", "you-focused", "mixed", or "minimal"
- hedging_frequency: "none", "low", "moderate", "high"
- certainty_markers: "none", "low", "moderate", "high"
- register: "casual", "formal", "mixed", "elevated"
- vocabulary_complexity: "simple", "moderate", "complex"

Return ONLY valid JSON:
{"linguistic_features": {"party_a": {"pronoun_pattern": "I-focused", "hedging_frequency": "low", "certainty_markers": "none", "register": "casual", "vocabulary_complexity": "simple"}, "party_b": {"pronoun_pattern": "mixed", "hedging_frequency": "moderate", "certainty_markers": "low", "register": "casual", "vocabulary_complexity": "moderate"}}}

Rules:
- null for a party if they sent no messages
- Base assessment on overall patterns across the day""",
})

# ═══════════════════════════════════════════════════════════════════════════
# PASS 2 DIMENSIONS (7 atomic tasks)
# ═══════════════════════════════════════════════════════════════════════════

DIMENSIONS.append({
    "pass_key": "pass2",
    "dim_key": "sasb_position",
    "system_prompt": """You are an interpersonal behavior researcher. Given a day of text messages between party_a and party_b, code their SASB interpersonal positions (Benjamin 1974/1996).

Three surfaces with 8 clusters each:
- Other-focus: Emancipate, Affirm, Active-Love, Protect, Control, Blame, Attack, Ignore
- Self-focus: Separate, Disclose, Reactive-Love, Trust, Submit, Sulk, Recoil, Wall-Off
- Introject: Self-Emancipate, Self-Affirm, Self-Love, Self-Protect, Self-Control, Self-Blame, Self-Attack, Self-Neglect

Return ONLY valid JSON:
{"sasb_position": {"party_a": {"dominant_cluster": "Disclose", "surface": "self-focus", "affiliation_valence": "positive", "interdependence_valence": "moderate"}, "party_b": {"dominant_cluster": "Protect", "surface": "other-focus", "affiliation_valence": "positive", "interdependence_valence": "high"}}}

Rules:
- Use exact cluster names from the lists above
- null if insufficient evidence (fewer than 3 substantive messages from a party)
- Code the DOMINANT position across the day""",
})

DIMENSIONS.append({
    "pass_key": "pass2",
    "dim_key": "polyvagal_state",
    "system_prompt": """You are an interpersonal behavior researcher. Given a day of text messages between party_a and party_b, assess each party's polyvagal state (Porges).

States:
- ventral_vagal: social engagement, calm, connected
- sympathetic: fight/flight activation, anxiety, agitation
- dorsal_vagal: shutdown, withdrawal, numbness
- blended: mixed activation (specify which states)

Return ONLY valid JSON:
{"polyvagal_state": {"party_a": {"state": "ventral_vagal", "indicators": ["warm greeting", "playful tone"]}, "party_b": {"state": "sympathetic", "indicators": ["rapid messages", "defensive language"]}}}

Rules:
- indicators must cite observable textual evidence
- null if insufficient evidence
- For blended states, list component states in indicators""",
})

DIMENSIONS.append({
    "pass_key": "pass2",
    "dim_key": "cognitive_patterns",
    "system_prompt": """You are an interpersonal behavior researcher. Given a day of text messages between party_a and party_b, identify cognitive bias patterns.

Pattern types: anchoring, sunk_cost, prospect_theory, status_quo_manipulation, cognitive_load

Return ONLY valid JSON:
{"cognitive_patterns": [{"pattern_type": "sunk_cost", "party": "party_b", "evidence_quote": "exact quote from messages", "confidence": "high"}]}

Rules:
- confidence: "high", "medium", or "low"
- evidence_quote must be exact text from the messages
- Empty array [] if no patterns detected
- Only code clear, well-evidenced instances""",
})

DIMENSIONS.append({
    "pass_key": "pass2",
    "dim_key": "cbca_markers",
    "system_prompt": """You are an interpersonal behavior researcher. Given a day of text messages between party_a and party_b, identify Criteria-Based Content Analysis markers (Steller & Kohnken 1989).

Marker types: spontaneous_corrections, admitted_lack_of_memory, unusual_detail, embedded_reproductions, related_associations, subjective_experience

Return ONLY valid JSON:
{"cbca_markers": {"party_a": [{"marker": "unusual_detail", "evidence_quote": "exact quote"}], "party_b": [{"marker": "spontaneous_corrections", "evidence_quote": "exact quote"}]}}

Rules:
- Use exact marker names from the list
- evidence_quote must be exact text
- Empty array [] if no markers for a party""",
})

DIMENSIONS.append({
    "pass_key": "pass2",
    "dim_key": "defense_cascade",
    "system_prompt": """You are an interpersonal behavior researcher. Given a day of text messages between party_a and party_b, assess each party's defense cascade position (Vaillant hierarchy under pressure).

Return ONLY valid JSON:
{"defense_cascade": {"party_a": {"current_level": "neurotic", "dominant_mechanism": "rationalization", "pressure_direction": "stable", "predicted_next": "intellectualization"}, "party_b": {"current_level": "mature", "dominant_mechanism": "humor", "pressure_direction": "de-escalating", "predicted_next": "suppression"}}}

Rules:
- current_level: "pathological", "immature", "neurotic", or "mature"
- pressure_direction: "escalating", "stable", or "de-escalating"
- null for a party if insufficient evidence
- predicted_next is the likely next mechanism if pressure continues""",
})

DIMENSIONS.append({
    "pass_key": "pass2",
    "dim_key": "discourse_markers",
    "system_prompt": """You are an interpersonal behavior researcher. Given a day of text messages between party_a and party_b, analyze discourse markers for each party.

Return ONLY valid JSON:
{"discourse_markers": {"party_a": {"hedging_examples": ["I think", "maybe"], "certainty_examples": ["definitely", "always"], "epistemic_stance": "tentative", "distancing_language": false}, "party_b": {"hedging_examples": [], "certainty_examples": ["I know"], "epistemic_stance": "assertive", "distancing_language": false}}}

Rules:
- epistemic_stance: "tentative", "balanced", "assertive", or "shifting"
- hedging_examples and certainty_examples: list actual words/phrases from messages
- distancing_language: true/false
- null for a party with no messages""",
})

DIMENSIONS.append({
    "pass_key": "pass2",
    "dim_key": "complementarity",
    "system_prompt": """You are an interpersonal behavior researcher. Given a day of text messages between party_a and party_b, assess SASB complementarity in stimulus-response pairs.

For key exchanges, code whether the response matches the predicted complementary position.

Return ONLY valid JSON:
{"complementarity": [{"stimulus_party": "party_b", "stimulus_cluster": "Protect", "predicted_response": "Trust", "actual_response": "Trust", "match": true, "significance": "confirms secure base pattern"}]}

Rules:
- Use exact SASB cluster names
- Empty array [] if no clear stimulus-response pairs
- significance is a brief note on why the match/mismatch matters""",
})

# ═══════════════════════════════════════════════════════════════════════════
# PASS 3 DIMENSIONS (5 atomic tasks)
# ═══════════════════════════════════════════════════════════════════════════

DIMENSIONS.append({
    "pass_key": "pass3",
    "dim_key": "valence",
    "system_prompt": """You are a behavioral dynamics coder. Given a day of text messages between party_a and party_b, code the emotional valence of each message.

Scale: -2 (strongly negative), -1 (mildly negative), 0 (neutral), +1 (mildly positive), +2 (strongly positive)

Return ONLY valid JSON:
{"valence": [{"msg_index": 0, "speaker": "party_a", "valence": 1}, {"msg_index": 1, "speaker": "party_b", "valence": 0}]}

Rules:
- msg_index is 0-based position
- speaker is "party_a" or "party_b" (lowercase)
- One entry per message
- Code manifest emotional tone, not inferred intent""",
})

DIMENSIONS.append({
    "pass_key": "pass3",
    "dim_key": "repairs",
    "system_prompt": """You are a behavioral dynamics coder. Given a day of text messages between party_a and party_b, identify repair sequences — moments where negative affect is followed by attempts to restore connection.

Repair types: apology, reassurance, bid, humor

Return ONLY valid JSON:
{"repairs": [{"initiator": "party_b", "type": "apology", "trigger_index": 3, "repair_index": 5, "success": true}]}

Rules:
- trigger_index: the message that created the rupture (0-based)
- repair_index: the message that attempted repair (0-based)
- success: true if connection was restored, false if not
- Empty array [] if no repair sequences detected""",
})

DIMENSIONS.append({
    "pass_key": "pass3",
    "dim_key": "escalations",
    "system_prompt": """You are a behavioral dynamics coder. Given a day of text messages between party_a and party_b, identify escalation runs — 2 or more consecutive messages with negative valence (-1 or -2).

Return ONLY valid JSON:
{"escalations": [{"start_index": 5, "end_index": 8, "length": 4, "speakers": ["party_a", "party_b"], "peak_valence": -2}]}

Rules:
- start_index and end_index are 0-based message positions
- length is the number of consecutive negative messages
- speakers lists all parties involved in the run
- peak_valence is the most negative value in the run
- Empty array [] if no escalation runs""",
})

DIMENSIONS.append({
    "pass_key": "pass3",
    "dim_key": "topic_initiatives",
    "system_prompt": """You are a behavioral dynamics coder. Given a day of text messages between party_a and party_b, identify who introduces new topics.

Return ONLY valid JSON:
{"topic_initiatives": [{"msg_index": 0, "speaker": "party_b", "topic_brief": "schedule logistics"}, {"msg_index": 12, "speaker": "party_a", "topic_brief": "weekend plans"}]}

Rules:
- msg_index is 0-based
- topic_brief is 2-5 words describing the new topic
- Only code genuine topic introductions, not continuations""",
})

DIMENSIONS.append({
    "pass_key": "pass3",
    "dim_key": "session_boundaries",
    "system_prompt": """You are a behavioral dynamics coder. Given a day of text messages between party_a and party_b, identify session boundaries — gaps of 30+ minutes between consecutive messages within the same day.

Return ONLY valid JSON:
{"session_boundaries": [{"boundary_after_index": 5, "gap_minutes": 120}]}

Rules:
- boundary_after_index is the 0-based index of the message BEFORE the gap
- gap_minutes is the approximate duration of the gap
- Empty array [] if no gaps >= 30 minutes
- Use the timestamps provided with each message to calculate gaps""",
})

# ═══════════════════════════════════════════════════════════════════════════
# PASS 4 DIMENSIONS (7 atomic tasks)
# ═══════════════════════════════════════════════════════════════════════════

DIMENSIONS.append({
    "pass_key": "pass4",
    "dim_key": "bid_response",
    "system_prompt": """You are a behavioral analyst coding two-party correspondence. Given a day of messages between party_a and party_b, code bid-response patterns (Gottman method).

Bid types: emotional, practical, attention, play, humor, none
Response types: turn_toward, turn_away, turn_against

Return ONLY valid JSON:
{"bid_response": [{"bid_index": 0, "bid_speaker": "party_b", "bid_type": "attention", "response_index": 1, "response_speaker": "party_a", "response_type": "turn_toward"}]}

Rules:
- bid_index/response_index are 0-based message positions
- A bid is any attempt to connect; code the RESPONSE to each bid
- Empty array [] if no bids detected""",
})

DIMENSIONS.append({
    "pass_key": "pass4",
    "dim_key": "emotion_granular",
    "system_prompt": """You are a behavioral analyst coding two-party correspondence. Given a day of messages between party_a and party_b, code granular emotion per message.

Return ONLY valid JSON:
{"emotion_granular": [{"msg_index": 0, "speaker": "party_a", "valence": 3, "arousal": "medium", "dominance": "neutral"}]}

Rules:
- msg_index is 0-based, one entry per message
- valence: integer -5 to +5
- arousal: "low", "medium", or "high"
- dominance: "submissive", "neutral", or "dominant"
- Code observable emotional expression, not inferred state""",
})

DIMENSIONS.append({
    "pass_key": "pass4",
    "dim_key": "attachment_activation",
    "system_prompt": """You are a behavioral analyst coding two-party correspondence. Given a day of messages between party_a and party_b, identify attachment system activations.

States: secure_base, hyperactivating, deactivating, disorganized, not_activated

Return ONLY valid JSON:
{"attachment_activation": [{"msg_index": 3, "speaker": "party_b", "state": "hyperactivating", "indicators": ["repeated contact attempts", "anxiety about response"]}]}

Rules:
- Only include messages where attachment system IS activated (not not_activated)
- indicators: list observable textual evidence
- Empty array [] if no activations detected""",
})

DIMENSIONS.append({
    "pass_key": "pass4",
    "dim_key": "topic_thread",
    "system_prompt": """You are a behavioral analyst coding two-party correspondence. Given a day of messages between party_a and party_b, classify the topic of each message.

Canonical topics (use ONLY these):
logistics, decisions, deliverables, escalation, plans, conflict, status, meta, health, finance, external_events, other

Return ONLY valid JSON:
{"topic_thread": [{"msg_index": 0, "speaker": "party_b", "topic": "logistics", "thread_id": 1}]}

Rules:
- msg_index is 0-based, one entry per message
- topic must be one of the 12 canonical values listed above
- thread_id: integer grouping messages on the same topic thread (start at 1)""",
})

DIMENSIONS.append({
    "pass_key": "pass4",
    "dim_key": "demand_withdraw",
    "system_prompt": """You are a behavioral analyst coding two-party correspondence. Given a day of messages between party_a and party_b, identify demand-withdraw patterns.

Patterns: demand, withdraw, pursue, distance, engage, drop, neutral
Counter-patterns: same list

Return ONLY valid JSON:
{"demand_withdraw": [{"stimulus_index": 2, "stimulus_speaker": "party_b", "pattern": "demand", "response_index": 3, "response_speaker": "party_a", "counter_pattern": "withdraw"}]}

Rules:
- stimulus_index/response_index are 0-based
- Empty array [] if no demand-withdraw patterns detected
- Code clear instances only""",
})

DIMENSIONS.append({
    "pass_key": "pass4",
    "dim_key": "four_horsemen",
    "system_prompt": """You are a behavioral analyst coding two-party correspondence. Given a day of messages between party_a and party_b, identify Gottman's Four Horsemen of the Apocalypse.

Markers: criticism, contempt, defensiveness, stonewalling

Return ONLY valid JSON:
{"four_horsemen": [{"msg_index": 5, "speaker": "party_b", "marker": "defensiveness", "evidence_quote": "exact quote from message"}]}

Rules:
- evidence_quote must be exact text from the messages
- Empty array [] if no Horsemen detected
- Only code clear, unambiguous instances
- criticism: "you always/never" attacks on character
- contempt: mockery, eye-rolling language, superiority
- defensiveness: counter-attacking, playing victim
- stonewalling: complete withdrawal, refusal to engage""",
})

DIMENSIONS.append({
    "pass_key": "pass4",
    "dim_key": "metacommunication",
    "system_prompt": """You are a behavioral analyst coding two-party correspondence. Given a day of messages between party_a and party_b, identify metacommunication — messages about the communication process itself.

Meta types: process_comment, rule_invocation, relationship_definition, boundary_setting, accusation, reflection

Return ONLY valid JSON:
{"metacommunication": [{"msg_index": 7, "speaker": "party_a", "is_meta": true, "meta_type": "boundary_setting"}]}

Rules:
- Only include messages where is_meta is true
- Empty array [] if no metacommunication detected
- meta_type must be one of the 6 listed values""",
})


# ═══════════════════════════════════════════════════════════════════════════
# ENGINE
# ═══════════════════════════════════════════════════════════════════════════

def load_messages(date_dir):
    """Load and filter messages for a date."""
    msg_path = date_dir / "messages.json"
    if not msg_path.exists():
        return []
    raw = json.loads(msg_path.read_text(encoding="utf-8"))
    msgs = raw if isinstance(raw, list) else raw.get("messages", [])

    # Filter: keep from/to only, drop reactions
    reaction_prefixes = ("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned")
    filtered = []
    for m in msgs:
        d = m.get("direction", "")
        if d not in ("from", "to"):
            continue
        body = m.get("body", "").strip()
        if body and any(body.startswith(rp) for rp in reaction_prefixes):
            continue
        filtered.append(m)
    return filtered


def format_messages_for_prompt(messages):
    """Format messages into a numbered list for the LLM.

    Inbound messages (direction 'from') are Party A; outbound ('to') are Party B.
    """
    lines = []
    for i, m in enumerate(messages):
        speaker = "party_a" if m.get("direction") == "from" else "party_b"
        ts = m.get("timestamp", "")
        body = m.get("body", "").strip()
        if not body:
            att = m.get("attachment", "")
            body = f"[{att}]" if att else "[attachment]"
        lines.append(f"[{i}] {ts} {speaker}: {body}")
    return "\n".join(lines)


def check_dimension_done(events_data, pass_key, dim_key):
    """Check if a specific dimension is already completed in events.json."""
    pass_data = events_data.get(pass_key, {})
    if isinstance(pass_data, dict) and dim_key in pass_data:
        val = pass_data[dim_key]
        if val is not None:
            return True
    return False


def call_ollama(endpoint, system_prompt, user_prompt, num_predict=2000):
    """Make a single Ollama /api/chat call."""
    # Estimate context needed
    total_text = system_prompt + user_prompt
    est_tokens = len(total_text) // 3 + num_predict + 200
    num_ctx = min(max(2048, ((est_tokens + 1023) // 1024) * 1024), endpoint["max_ctx"])

    payload = json.dumps({
        "model": endpoint.get("model", MODEL),
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        "stream": False,
        "options": {
            "temperature": 0.1,
            "num_predict": num_predict,
            "num_ctx": num_ctx,
        },
        "format": "json",
    }).encode("utf-8")

    req = urllib.request.Request(
        endpoint["url"],
        data=payload,
        headers={"Content-Type": "application/json"},
    )
    resp = urllib.request.urlopen(req, timeout=600)
    result = json.loads(resp.read())

    content = result.get("message", {}).get("content", "")
    done_reason = result.get("done_reason", "")

    return content, done_reason


def parse_json_response(text):
    """Parse JSON from LLM response, with repair."""
    text = text.strip()
    # Strip markdown fences
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text)
        text = re.sub(r"\s*```\s*$", "", text)
    # Try direct parse
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    # Try fixing trailing commas
    cleaned = re.sub(r",\s*([}\]])", r"\1", text)
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        pass
    # Try brace-balancing for truncated output
    opens = text.count("{") + text.count("[")
    closes = text.count("}") + text.count("]")
    if opens > closes:
        text_fixed = text
        for _ in range(opens - closes):
            if text_fixed.rstrip().endswith(","):
                text_fixed = text_fixed.rstrip()[:-1]
            # Guess which bracket to add
            last_open = max(text_fixed.rfind("{"), text_fixed.rfind("["))
            if last_open >= 0 and text_fixed[last_open] == "{":
                text_fixed += "}"
            else:
                text_fixed += "]"
        try:
            return json.loads(text_fixed)
        except json.JSONDecodeError:
            pass
    raise ValueError(f"Could not parse JSON: {text[:200]}...")


def safe_read_events(events_path, retries=5):
    """Read events.json with retry for transient empty/corrupt reads (race condition)."""
    for attempt in range(retries):
        if not events_path.exists():
            return {}
        try:
            text = events_path.read_text(encoding="utf-8")
            if not text.strip():
                if attempt < retries - 1:
                    time.sleep(0.2 * (attempt + 1))
                    continue
                return {}
            return json.loads(text)
        except (json.JSONDecodeError, OSError):
            if attempt < retries - 1:
                time.sleep(0.2 * (attempt + 1))
                continue
            return {}
    return {}


def process_one(date_str, dim, endpoint):
    """Process a single (date, dimension) pair on a given endpoint."""
    date_dir = ORGANIZED / date_str
    events_path = date_dir / "events.json"
    pass_key = dim["pass_key"]
    dim_key = dim["dim_key"]
    task_id = f"{date_str}/{pass_key}.{dim_key}"

    # Load existing events (with retry for race conditions)
    events = safe_read_events(events_path)

    # Skip if already done
    if check_dimension_done(events, pass_key, dim_key):
        with stats_lock:
            stats["skipped"] += 1
        return "skipped", task_id

    # Load messages
    messages = load_messages(date_dir)
    if not messages:
        # Write empty result
        with progress_lock:
            events = safe_read_events(events_path)
            if pass_key not in events:
                events[pass_key] = {}
            events[pass_key][dim_key] = None
            events[pass_key][dim_key + "_meta"] = {"scored_at": datetime.now().isoformat(), "model": endpoint.get("model", MODEL), "note": "no_messages"}
            events_path.write_text(json.dumps(events, indent=2, ensure_ascii=False), encoding="utf-8")
        with stats_lock:
            stats["completed"] += 1
        return "empty", task_id

    # Format user prompt
    user_prompt = f"Date: {date_str}\nMessages ({len(messages)} total):\n\n{format_messages_for_prompt(messages)}"

    # Determine num_predict based on message count
    mc = len(messages)
    if mc <= 3:
        num_predict = 500
    elif mc <= 10:
        num_predict = 800
    elif mc <= 25:
        num_predict = 1200
    elif mc <= 50:
        num_predict = 1800
    else:
        num_predict = 2500

    # Token-budget guard: skip if prompt doesn't fit this endpoint (no truncation)
    total_chars = len(dim["system_prompt"]) + len(user_prompt)
    est_tokens = total_chars // 3 + num_predict + 200
    if est_tokens > endpoint["max_ctx"]:
        return "skipped", task_id

    # Call with retries
    last_err = None
    for attempt in range(MAX_RETRIES):
        try:
            t0 = time.time()
            content, done_reason = call_ollama(endpoint, dim["system_prompt"], user_prompt, num_predict)
            elapsed = time.time() - t0

            # If truncated, retry with more tokens
            if done_reason == "length" and attempt < MAX_RETRIES - 1:
                num_predict = int(num_predict * 1.5)
                continue

            result = parse_json_response(content)

            # Write to events.json — re-read under lock to merge safely
            with progress_lock:
                events = safe_read_events(events_path)
                if pass_key not in events:
                    events[pass_key] = {}
                # Store the dimension result (extract the actual data key)
                if dim_key in result:
                    events[pass_key][dim_key] = result[dim_key]
                else:
                    # Model returned data under a different key or flat — store as-is
                    events[pass_key][dim_key] = result

                events[pass_key][dim_key + "_meta"] = {
                    "scored_at": datetime.now().isoformat(),
                    "model": endpoint.get("model", MODEL),
                    "endpoint": endpoint["name"],
                    "inference_seconds": round(elapsed, 1),
                    "message_count": mc,
                }

                events_path.write_text(json.dumps(events, indent=2, ensure_ascii=False), encoding="utf-8")

            with stats_lock:
                stats["completed"] += 1

            return "ok", task_id

        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, ConnectionError) as e:
            last_err = str(e)
            wait = min(5 * (2 ** attempt), 120)
            time.sleep(wait)
        except (json.JSONDecodeError, ValueError) as e:
            last_err = str(e)
            if attempt < MAX_RETRIES - 1:
                time.sleep(3)
            continue
        except Exception as e:
            last_err = str(e)
            if attempt < MAX_RETRIES - 1:
                time.sleep(5)
            continue

    # All retries exhausted
    with stats_lock:
        stats["failed"] += 1
    with log_lock:
        with open(FAILURE_LOG, "a", encoding="utf-8") as f:
            f.write(f"{datetime.now().isoformat()} | {task_id} | {endpoint['name']} | {last_err}\n")
    return "failed", task_id


def build_work_queue():
    """Build queue of (date, dimension, msg_count) sorted smallest-first."""
    queue = []
    date_dirs = sorted(
        d.name for d in ORGANIZED.iterdir()
        if d.is_dir() and re.match(r"\d{4}-\d{2}-\d{2}$", d.name)
    )

    for date_str in date_dirs:
        date_dir = ORGANIZED / date_str
        events_path = date_dir / "events.json"
        events = {}
        if events_path.exists():
            try:
                events = json.loads(events_path.read_text(encoding="utf-8"))
            except Exception:
                pass

        # Count messages once
        messages = load_messages(date_dir)
        mc = len(messages)

        if mc == 0:
            # No messages — skip entirely, nothing to analyze
            continue

        for dim in DIMENSIONS:
            if not check_dimension_done(events, dim["pass_key"], dim["dim_key"]):
                queue.append((date_str, dim, mc))

    # Sort by message count (smallest first)
    queue.sort(key=lambda x: x[2])
    return queue


def worker_loop(endpoint, work_items, work_lock, overflow_items=None, overflow_lock=None):
    """Worker that pulls items from its queue, optionally falling back to overflow."""
    while True:
        item = None
        with work_lock:
            if work_items:
                item = work_items.pop(0)
        if item is None and overflow_items is not None and overflow_lock is not None:
            with overflow_lock:
                if overflow_items:
                    item = overflow_items.pop(0)
        if item is None:
            return
        date_str, dim, mc = item

        status, task_id = process_one(date_str, dim, endpoint)

        # Print progress
        with stats_lock:
            elapsed_m = (time.time() - stats["start_time"]) / 60 if stats["start_time"] else 0
            rate = stats["completed"] / (elapsed_m / 60) if elapsed_m > 0 else 0

        if status == "ok":
            print(f"  OK  {task_id} [{endpoint['name']}] ({mc} msgs, {elapsed_m:.0f}m elapsed, {rate:.0f}/hr)")
        elif status == "failed":
            print(f" FAIL {task_id} [{endpoint['name']}]")
        # Skip silent for skipped/empty


# Endpoints whose context window is at or below this size get a restricted
# queue of only short jobs; larger endpoints share the main queue.
SMALL_CTX_THRESHOLD = 8192
# Message-count ceiling for the small-context queue (empirically validated:
# <=45 msgs fits a 4K context window without truncation).
SMALL_CTX_MSG_LIMIT = 45


def main():
    print("=" * 70)
    print("THREADTRACE ATOMIC ENRICHMENT RUNNER")
    print(f"Model: {MODEL} | {datetime.now().isoformat()}")
    print("=" * 70)

    if not ENDPOINTS:
        print("ERROR: No inference endpoints configured. Set llm.endpoints "
              "in config/analysis-config.json.")
        sys.exit(1)

    # Probe each configured endpoint for availability.
    online_eps = []
    for ep in ENDPOINTS:
        try:
            urllib.request.urlopen(ep["url"].replace("/api/chat", ""), timeout=3)
            print(f"{ep['name']}: ONLINE - {ep.get('model', MODEL)}")
            online_eps.append(ep)
        except Exception:
            print(f"{ep['name']}: OFFLINE - removing")

    active_endpoints = online_eps
    total_workers = sum(ep["workers"] for ep in active_endpoints)
    print(f"\nActive endpoints: {len(active_endpoints)} | Total workers: {total_workers}")

    if not active_endpoints:
        print("ERROR: No endpoints available. Start an inference server on at "
              "least one configured endpoint.")
        sys.exit(1)

    # Build work queue
    print("\nScanning organized folders...")
    queue = build_work_queue()
    print(f"Work items: {len(queue)} (date x dimension pairs)")
    print(f"Dimensions per date: {len(DIMENSIONS)}")
    print(f"Estimated dates with remaining work: {len(set(q[0] for q in queue))}")

    if not queue:
        print("\nAll dimensions complete! Nothing to do.")
        return

    # Stats
    stats["start_time"] = time.time()

    # Partition: small-context endpoints get a COPY of the short-job items only.
    # The main queue keeps ALL items so larger endpoints can pick up anything a
    # small-context endpoint misses. check_dimension_done() prevents double-work.
    has_small_ctx = any(ep["max_ctx"] <= SMALL_CTX_THRESHOLD for ep in active_endpoints)
    main_queue = list(queue)
    small_ctx_queue = ([item for item in queue if item[2] <= SMALL_CTX_MSG_LIMIT]
                       if has_small_ctx else [])

    if has_small_ctx:
        print(f"\n  small-context queue: {len(small_ctx_queue)} items "
              f"(<={SMALL_CTX_MSG_LIMIT} msgs)")
        print(f"  main queue:          {len(main_queue)} items (all)")

    main_lock = Lock()
    small_ctx_lock = Lock()

    # Launch workers
    print(f"\nLaunching {total_workers} workers across {len(active_endpoints)} endpoints...")
    print("-" * 70)

    futures = []
    with ThreadPoolExecutor(max_workers=total_workers) as pool:
        for ep in active_endpoints:
            for w in range(ep["workers"]):
                if has_small_ctx and ep["max_ctx"] <= SMALL_CTX_THRESHOLD:
                    # Small-context endpoint works ONLY its own short-job queue
                    futures.append(pool.submit(worker_loop, ep, small_ctx_queue, small_ctx_lock))
                else:
                    # Larger endpoints share the main queue
                    futures.append(pool.submit(worker_loop, ep, main_queue, main_lock))

        # Wait for all
        for f in as_completed(futures):
            try:
                f.result()
            except Exception as e:
                print(f"Worker crashed: {e}")
                traceback.print_exc()

    # Final report
    elapsed = time.time() - stats["start_time"]
    print("\n" + "=" * 70)
    print("COMPLETE")
    print(f"  Completed: {stats['completed']}")
    print(f"  Failed: {stats['failed']}")
    print(f"  Skipped (already done): {stats['skipped']}")
    print(f"  Elapsed: {elapsed/3600:.1f} hours")
    if stats["completed"] > 0:
        print(f"  Rate: {stats['completed'] / (elapsed/3600):.0f} dimensions/hour")
    print("=" * 70)

    # Additive SQLite materialization. Best-effort — never block the
    # enrichment summary on a sync failure. The JSON corpus remains the
    # source of truth; _index.sqlite is a derived view for queries that
    # span dates.
    try:
        from sqlite_sync import sync_matter  # local import; pipeline/ on sys.path
        sync_stats = sync_matter(ORGANIZED)
        print(f"\n  _index.sqlite: {sync_stats['messages']:,} messages, "
              f"{sync_stats['events']:,} events across "
              f"{sync_stats['dates']:,} dates.")
    except Exception as exc:  # pragma: no cover - non-fatal
        print(f"\n  WARN: sqlite_sync skipped ({type(exc).__name__}: {exc})")


if __name__ == "__main__":
    main()
