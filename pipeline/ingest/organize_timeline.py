#!/usr/bin/env python3
"""
organize_timeline.py — Ingest Phase 1: Parse text messages, transcripts, and
observer/AI conversations into a date-folder timeline structure.

Usage:
    python organize_timeline.py [--source-dir DIR] [--output-dir DIR]

Defaults:
    --source-dir  = <raw inputs>  (corpus_root().parent / "raw")
    --output-dir  = corpus_root() from config

Phase 2 (LLM event tagging):
    python organize_timeline.py --tag
    Sends content to a configured LLM endpoint for event tagging plus
    transcript/observer date-matching.

Requirements: Python 3.8+ stdlib only (no pip installs).
"""

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root, llm_endpoints

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SEPARATOR = "----------------------------------------------------"
SEPARATOR_RE = re.compile(r"^-{40,}$")

# Header line: "2022-03-14 07:47:15 from Party A (+15551234567) - Read"
#           or "2022-03-14 07:48:00 to Party A - Read"
#           or "2024-12-02 21:02:20 notification"
HEADER_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s+"       # timestamp
    r"(from|to)\s+"                                       # direction
    r"(.*?)"                                              # contact name (+ optional phone)
    r"\s*-\s*(Read|Delivered|Sent)$"                       # status
)
NOTIFICATION_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s+"       # timestamp
    r"(notification)\s*$"                                 # notification type
)

# Contact name with optional phone: "Party A (+15551234567)" -> "Party A"
CONTACT_PHONE_RE = re.compile(r"^(.*?)\s*\(\+?\d+\)$")

# Message type classifiers
REACTION_LEGACY_RE = re.compile(
    r"^(Loved|Liked|Disliked|Laughed at|Emphasized|Questioned)\s+"
    r"("
    r'".*"'                                               # quoted text
    r"|an? (?:image|movie|video|audio message)"           # media tapback
    r")$",
    re.DOTALL
)
REACTION_EMOJI_RE = re.compile(
    r'^Reacted\s+(.+?)\s+to\s+"(.*)"$',
    re.DOTALL
)
REPLY_RE = re.compile(
    r"^➜ Replying to .+?, \d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}:\s*«\s*(.*?)\s*»",
    re.DOTALL
)
ATTACHMENT_RE = re.compile(
    r"^(.+?)\s*\((Image|Video|Audio)\)$"
)

# Transcript speaker labels
SPEAKER_LABEL_RE = re.compile(r"^\[Speaker \d+\]$")

# Observer/AI turn delimiters
OBSERVER_YOU_RE = re.compile(r"^You said:\s*$")
OBSERVER_AI_RE = re.compile(r"^ChatGPT said:\s*$")

# TurboScribe boilerplate
TURBOSCRIBE_RE = re.compile(r"^\(Transcribed by TurboScribe\.ai")
TURBOSCRIBE_LIMIT_RE = re.compile(r"^\(This file is longer than")

# ---------------------------------------------------------------------------
# Message parser
# ---------------------------------------------------------------------------

def classify_message(body: str) -> str:
    """Classify a message body into a type string."""
    stripped = body.strip()
    if not stripped:
        return "empty"
    if REACTION_EMOJI_RE.match(stripped):
        return "reaction_emoji"
    if REACTION_LEGACY_RE.match(stripped):
        return "reaction_legacy"
    if REPLY_RE.match(stripped):
        return "reply"
    if ATTACHMENT_RE.match(stripped):
        # Could be multi-line with text + attachment; check first line
        first_line = stripped.split("\n")[0].strip()
        if ATTACHMENT_RE.match(first_line) and "\n" not in stripped.strip():
            return "attachment"
    # Check if body contains attachment alongside text
    lines = stripped.split("\n")
    for line in lines:
        if ATTACHMENT_RE.match(line.strip()):
            return "text_with_attachment"
    return "text"


def parse_contact_name(raw: str) -> str:
    """Strip phone number from contact string."""
    m = CONTACT_PHONE_RE.match(raw.strip())
    return m.group(1).strip() if m else raw.strip()


def parse_messages(filepath: Path) -> tuple:
    """
    Parse the text messages file into a list of message dicts.
    Returns (messages_by_date, parse_errors).
    
    messages_by_date: dict[str, list[dict]]
    parse_errors: list[dict]
    """
    messages_by_date = defaultdict(list)
    parse_errors = []
    
    text = filepath.read_text(encoding="utf-8", errors="replace")
    
    # Split on the separator line
    blocks = re.split(r"\n?-{40,}\n", text)
    
    total_blocks = 0
    parsed_blocks = 0
    
    for block in blocks:
        block = block.strip()
        if not block:
            continue
        
        total_blocks += 1
        lines = block.split("\n")
        
        # Expected structure:
        # Line 0: Contact name ("Party A")
        # Line 1: Header with timestamp, direction, status
        # Line 2: (blank)
        # Line 3+: Message body
        
        # Find the header line (may not be exactly line 1 if there's quirky formatting)
        header_match = None
        notif_match = None
        header_idx = -1
        for i, line in enumerate(lines):
            m = HEADER_RE.match(line.strip())
            if m:
                header_match = m
                header_idx = i
                break
            n = NOTIFICATION_RE.match(line.strip())
            if n:
                notif_match = n
                header_idx = i
                break
        
        if not header_match and not notif_match:
            parse_errors.append({
                "block_number": total_blocks,
                "reason": "no_header_match",
                "preview": block[:200]
            })
            continue
        
        # Handle notification messages (e.g., "You unsent a message")
        if notif_match:
            timestamp_str = notif_match.group(1)
            direction = "notification"
            contact_raw = ""
            status = "notification"
            contact = "System"
            date_str = timestamp_str[:10]
            time_str = timestamp_str[11:]
            raw_header = lines[header_idx].strip()
            body_lines = lines[header_idx + 1:]
            while body_lines and not body_lines[0].strip():
                body_lines = body_lines[1:]
            body = "\n".join(body_lines).strip()
            msg = {
                "timestamp": timestamp_str,
                "time": time_str,
                "direction": direction,
                "sender": "System",
                "contact": "System",
                "status": status,
                "type": "notification",
                "body": body,
                "raw_header": raw_header
            }
            messages_by_date[date_str].append(msg)
            parsed_blocks += 1
            continue
        
        timestamp_str = header_match.group(1)  # "2022-03-14 07:47:15"
        direction = header_match.group(2)       # "from" or "to"
        contact_raw = header_match.group(3)     # "Party A (+15551234567)"
        status = header_match.group(4)          # "Read" or "Delivered"
        
        contact = parse_contact_name(contact_raw)
        date_str = timestamp_str[:10]           # "2022-03-14"
        time_str = timestamp_str[11:]           # "07:47:15"
        raw_header = lines[header_idx].strip()
        
        # Body is everything after the header line (skip blank lines right after header)
        body_lines = lines[header_idx + 1:]
        # Strip leading blank lines
        while body_lines and not body_lines[0].strip():
            body_lines = body_lines[1:]
        body = "\n".join(body_lines).strip()
        
        msg_type = classify_message(body)
        
        msg = {
            "timestamp": timestamp_str,
            "time": time_str,
            "direction": direction,
            "sender": contact if direction == "from" else "You",
            "contact": contact,
            "status": status,
            "type": msg_type,
            "body": body,
            "raw_header": raw_header
        }
        
        messages_by_date[date_str].append(msg)
        parsed_blocks += 1
    
    # Sort messages within each date by timestamp
    for date_str in messages_by_date:
        messages_by_date[date_str].sort(key=lambda m: m["timestamp"])
    
    print(f"  Parsed {parsed_blocks:,} messages across {len(messages_by_date):,} days "
          f"({len(parse_errors)} parse errors)")
    
    return dict(messages_by_date), parse_errors


# ---------------------------------------------------------------------------
# Transcript indexer
# ---------------------------------------------------------------------------

def parse_transcripts(transcripts_dir: Path) -> list:
    """
    Index all transcripts in the Transcripts/ folder.
    Returns a list of transcript dicts.
    """
    transcripts = []
    
    if not transcripts_dir.exists():
        print(f"  WARNING: Transcripts directory not found: {transcripts_dir}")
        return transcripts
    
    for filepath in sorted(transcripts_dir.glob("*.txt")):
        text = filepath.read_text(encoding="utf-8", errors="replace")
        lines = text.strip().split("\n")
        
        # Check for speaker labels
        has_speaker_labels = any(SPEAKER_LABEL_RE.match(line.strip()) for line in lines)
        
        # Check for TurboScribe boilerplate
        is_turboscribe = any(TURBOSCRIBE_RE.match(line.strip()) for line in lines[:5])
        is_truncated = any(TURBOSCRIBE_LIMIT_RE.match(line.strip()) for line in lines[-5:])
        
        # Extract speakers if labeled
        speakers = set()
        if has_speaker_labels:
            for line in lines:
                if SPEAKER_LABEL_RE.match(line.strip()):
                    speakers.add(line.strip())
        
        # Parse into turns (if speaker labels exist)
        turns = []
        if has_speaker_labels:
            current_speaker = None
            current_lines = []
            for line in lines:
                stripped = line.strip()
                if TURBOSCRIBE_RE.match(stripped) or TURBOSCRIBE_LIMIT_RE.match(stripped):
                    continue
                if SPEAKER_LABEL_RE.match(stripped):
                    if current_speaker is not None:
                        turns.append({
                            "speaker": current_speaker,
                            "text": "\n".join(current_lines).strip()
                        })
                    current_speaker = stripped
                    current_lines = []
                else:
                    current_lines.append(line)
            if current_speaker and current_lines:
                turns.append({
                    "speaker": current_speaker,
                    "text": "\n".join(current_lines).strip()
                })
        
        # Clean content (strip TurboScribe boilerplate)
        clean_lines = []
        for line in lines:
            stripped = line.strip()
            if TURBOSCRIBE_RE.match(stripped) or TURBOSCRIBE_LIMIT_RE.match(stripped):
                continue
            clean_lines.append(line)
        clean_text = "\n".join(clean_lines).strip()
        
        transcript = {
            "filename": filepath.name,
            "filepath": str(filepath),
            "line_count": len(lines),
            "char_count": len(text),
            "has_speaker_labels": has_speaker_labels,
            "is_turboscribe": is_turboscribe,
            "is_truncated": is_truncated,
            "speakers": sorted(speakers),
            "turn_count": len(turns),
            "turns": turns,
            "content": clean_text,
            "content_preview": clean_text[:500],
            # Phase 2 stubs
            "matched_dates": [],
            "event_tags": [],
            "match_confidence": None,
            "match_reasoning": None
        }
        
        transcripts.append(transcript)
        print(f"    {filepath.name}: {len(lines)} lines, "
              f"speakers={'yes' if has_speaker_labels else 'no'}, "
              f"turns={len(turns)}, truncated={is_truncated}")
    
    return transcripts


# ---------------------------------------------------------------------------
# Observer/AI conversation indexer
# ---------------------------------------------------------------------------

def parse_observer_ai(filepath: Path) -> list:
    """
    Parse the observer/AI assistant async conversation into exchanges.
    Returns a list of exchange dicts.
    """
    exchanges = []
    
    if not filepath.exists():
        print(f"  WARNING: Observer file not found: {filepath}")
        return exchanges
    
    text = filepath.read_text(encoding="utf-8", errors="replace")
    lines = text.split("\n")
    
    # Parse into turns based on "You said:" and "ChatGPT said:" delimiters
    current_speaker = None
    current_lines = []
    exchange_id = 0
    
    for line in lines:
        stripped = line.strip()
        
        if OBSERVER_YOU_RE.match(stripped):
            # Save previous turn
            if current_speaker is not None:
                content = "\n".join(current_lines).strip()
                if content:  # Skip empty turns
                    exchanges.append({
                        "id": exchange_id,
                        "speaker": current_speaker,
                        "content": content,
                        "content_preview": content[:500],
                        "char_count": len(content),
                        "has_uploaded_image": "Uploaded image" in content,
                        # Phase 2 stubs
                        "matched_dates": [],
                        "event_tags": [],
                        "topics": [],
                        "match_confidence": None
                    })
                    exchange_id += 1
            current_speaker = "user"
            current_lines = []
        
        elif OBSERVER_AI_RE.match(stripped):
            # Save previous turn
            if current_speaker is not None:
                content = "\n".join(current_lines).strip()
                if content:
                    exchanges.append({
                        "id": exchange_id,
                        "speaker": current_speaker,
                        "content": content,
                        "content_preview": content[:500],
                        "char_count": len(content),
                        "has_uploaded_image": "Uploaded image" in content,
                        # Phase 2 stubs
                        "matched_dates": [],
                        "event_tags": [],
                        "topics": [],
                        "match_confidence": None
                    })
                    exchange_id += 1
            current_speaker = "assistant"
            current_lines = []
        
        else:
            current_lines.append(line)
    
    # Don't forget the last turn
    if current_speaker is not None:
        content = "\n".join(current_lines).strip()
        if content:
            exchanges.append({
                "id": exchange_id,
                "speaker": current_speaker,
                "content": content,
                "content_preview": content[:500],
                "char_count": len(content),
                "has_uploaded_image": "Uploaded image" in content,
                "matched_dates": [],
                "event_tags": [],
                "topics": [],
                "match_confidence": None
            })
    
    user_turns = sum(1 for e in exchanges if e["speaker"] == "user")
    ai_turns = sum(1 for e in exchanges if e["speaker"] == "assistant")
    print(f"    {len(exchanges)} exchanges ({user_turns} user, {ai_turns} assistant)")
    
    return exchanges


# ---------------------------------------------------------------------------
# Folder + JSON writer
# ---------------------------------------------------------------------------

def write_date_folders(messages_by_date: dict, output_dir: Path) -> dict:
    """
    Create one folder per date under output_dir/.
    Write messages.json and metadata.json into each.
    Returns summary stats.
    """
    stats = {
        "total_days": 0,
        "total_messages": 0,
        "date_range": {"first": None, "last": None},
        "dates": []
    }
    
    sorted_dates = sorted(messages_by_date.keys())
    
    if sorted_dates:
        stats["date_range"]["first"] = sorted_dates[0]
        stats["date_range"]["last"] = sorted_dates[-1]
    
    for date_str in sorted_dates:
        messages = messages_by_date[date_str]
        date_dir = output_dir / date_str
        date_dir.mkdir(parents=True, exist_ok=True)
        
        # Count directions and types
        from_count = sum(1 for m in messages if m["direction"] == "from")
        to_count = sum(1 for m in messages if m["direction"] == "to")
        type_counts = Counter(m["type"] for m in messages)
        
        times = [m["time"] for m in messages]
        
        # messages.json
        messages_data = {
            "date": date_str,
            "message_count": len(messages),
            "messages": messages
        }
        
        messages_path = date_dir / "messages.json"
        messages_path.write_text(
            json.dumps(messages_data, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        
        # metadata.json
        metadata = {
            "date": date_str,
            "message_count": len(messages),
            "from_count": from_count,
            "to_count": to_count,
            "first_message": times[0] if times else None,
            "last_message": times[-1] if times else None,
            "types": dict(type_counts),
            # Phase 2 stubs
            "matched_transcripts": [],
            "matched_observer_segments": [],
            "event_tags": [],
            "daily_summary": None
        }
        
        metadata_path = date_dir / "metadata.json"
        metadata_path.write_text(
            json.dumps(metadata, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        
        stats["total_days"] += 1
        stats["total_messages"] += len(messages)
        stats["dates"].append(date_str)
    
    return stats


# ---------------------------------------------------------------------------
# Phase 2: Event tagging via the configured LLM endpoint (parallel workers)
# ---------------------------------------------------------------------------


def _primary_endpoint() -> dict:
    """First configured LLM endpoint, or a sensible local default."""
    eps = llm_endpoints()
    if eps:
        return eps[0]
    return {
        "name": "local",
        "url": "http://localhost:11434/api/chat",
        "model": "qwen2.5:7b-instruct",
        "workers": 4,
        "max_ctx": 16384,
    }


_ENDPOINT = _primary_endpoint()
# Chat endpoint base — strip any trailing /api/* path so /v1 and /api can be derived.
_EP_URL = _ENDPOINT.get("url", "http://localhost:11434/api/chat")
LLM_ENDPOINT = re.sub(r"/(api|v1)(/.*)?$", "", _EP_URL.rstrip("/"))
DEFAULT_MODEL = _ENDPOINT.get("model", "qwen2.5:7b-instruct")
MAX_WORKERS = _ENDPOINT.get("workers", 4)
MAX_RETRIES = 2
REQUEST_TIMEOUT = 180  # seconds per LLM call

EVENT_TAG_SYSTEM_PROMPT = """You are a structured data extractor. Given a day of text messages between two parties, you extract events and metadata as JSON.

Rules:
- Return ONLY a single valid JSON object — no prose, no markdown, no explanation
- Each event must have exactly these keys: "time" (HH:MM), "summary" (string), "importance" (high/medium/low)
- "importance": high = fights, breakups, medical emergencies, major decisions; medium = plans, emotional moments; low = routine
- Be specific in summaries — include names, details, context

Required JSON keys:
{
  "events": [{"time": "HH:MM", "summary": "what happened", "importance": "high|medium|low"}],
  "topics": ["topic1", "topic2"],
  "emotional_tone": "one or two words",
  "key_decisions": ["decision1"],
  "people_mentioned": ["name1"],
  "daily_summary": "2-3 sentence summary"
}"""

TRANSCRIPT_MATCH_SYSTEM_PROMPT = """You are matching a phone call transcript to a specific date. You'll see the transcript content and a list of date summaries from text messages around that period.

Match the transcript to the most likely date(s) based on:
- Topics discussed in both the transcript and the text messages
- Names, events, appointments mentioned
- Emotional context, continuity of conversations
- References to plans ("tonight", "tomorrow", "yesterday")

Return ONLY valid JSON:
{
  "matched_dates": ["YYYY-MM-DD"],
  "confidence": 0.85,
  "reasoning": "Brief explanation of why these dates match"
}"""

OBSERVER_MATCH_SYSTEM_PROMPT = """You are matching an exchange from a coaching/strategy conversation to specific dates. The exchange is between a user and an AI assistant discussing events in the correspondence under analysis. You'll see the exchange content and a list of date summaries.

Match this exchange to the most likely date(s) it was discussing, based on:
- Events, situations, or emotions described
- Names, plans, or incidents referenced
- Temporal cues ("just happened", "tonight", "last night")

Return ONLY valid JSON:
{
  "matched_dates": ["YYYY-MM-DD"],
  "confidence": 0.75,
  "reasoning": "Brief explanation"
}"""


def llm_chat(messages: list, model: str = DEFAULT_MODEL, temperature: float = 0.3,
             response_format: str = None) -> str:
    """Send a chat completion request to the LLM endpoint. Returns the response
    text. Uses only stdlib (urllib). Retries on failure."""

    url = f"{LLM_ENDPOINT}/v1/chat/completions"
    body = {
        "model": model,
        "messages": messages,
        "temperature": temperature,
        "stream": False
    }
    if response_format == "json":
        body["response_format"] = {"type": "json_object"}
    
    payload = json.dumps(body).encode("utf-8")
    
    for attempt in range(MAX_RETRIES + 1):
        try:
            req = urllib.request.Request(
                url,
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST"
            )
            with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                return data["choices"][0]["message"]["content"]
        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, 
                KeyError, json.JSONDecodeError) as e:
            if attempt < MAX_RETRIES:
                wait = 2 ** attempt
                time.sleep(wait)
            else:
                raise RuntimeError(f"LLM endpoint failed after {MAX_RETRIES + 1} attempts: {e}")


def extract_json(text: str) -> dict:
    """Extract JSON from LLM response, handling markdown fences and preamble."""
    # Strip markdown code fences if present
    text = text.strip()
    if text.startswith("```"):
        # Remove opening fence (```json or ```)
        text = re.sub(r"^```(?:json)?\s*\n?", "", text)
        text = re.sub(r"\n?```\s*$", "", text)
    
    # Try direct parse
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    
    # Try to find balanced outermost braces
    start = text.find("{")
    if start != -1:
        depth = 0
        in_string = False
        escape = False
        end = start
        for i in range(start, len(text)):
            c = text[i]
            if escape:
                escape = False
                continue
            if c == '\\' and in_string:
                escape = True
                continue
            if c == '"' and not escape:
                in_string = not in_string
                continue
            if in_string:
                continue
            if c == '{':
                depth += 1
            elif c == '}':
                depth -= 1
                if depth == 0:
                    end = i
                    break
        
        candidate = text[start:end + 1]
        try:
            return json.loads(candidate)
        except json.JSONDecodeError:
            # Try fixing trailing commas before closing braces/brackets
            fixed = re.sub(r",\s*([}\]])", r"\1", candidate)
            try:
                return json.loads(fixed)
            except json.JSONDecodeError:
                pass
    
    return None


def format_messages_for_prompt(messages: list, max_chars: int = 12000) -> str:
    """Format a day's messages into a readable string for the LLM prompt.
    Truncates if too long to stay within context window."""
    lines = []
    total_chars = 0
    for m in messages:
        if m["type"] == "notification":
            continue  # Skip system notifications
        direction = "→" if m["direction"] == "to" else "←"
        sender = m["sender"]
        line = f"[{m['time']}] {direction} {sender}: {m['body']}"
        total_chars += len(line)
        if total_chars > max_chars:
            lines.append(f"... ({len(messages) - len(lines)} more messages truncated)")
            break
        lines.append(line)
    return "\n".join(lines)


def tag_single_date(date_dir: Path, model: str) -> dict:
    """Tag events for a single date folder. Returns result dict."""
    date_str = date_dir.name
    messages_path = date_dir / "messages.json"
    
    if not messages_path.exists():
        return {"date": date_str, "status": "skipped", "reason": "no messages.json"}
    
    # Check if already tagged
    events_path = date_dir / "events.json"
    if events_path.exists():
        return {"date": date_str, "status": "skipped", "reason": "already tagged"}
    
    with open(messages_path, encoding="utf-8") as f:
        data = json.load(f)
    
    messages = data.get("messages", [])
    if not messages:
        return {"date": date_str, "status": "skipped", "reason": "no messages"}
    
    # Format messages for prompt
    formatted = format_messages_for_prompt(messages)
    
    prompt = (
        f"Analyze the following text messages from {date_str} and return the structured JSON.\n\n"
        f"<messages date=\"{date_str}\" count=\"{len(messages)}\">\n"
        f"{formatted}\n"
        f"</messages>\n\n"
        f"Return ONLY the JSON object with keys: events, topics, emotional_tone, key_decisions, people_mentioned, daily_summary."
    )
    
    try:
        response = llm_chat([
            {"role": "system", "content": EVENT_TAG_SYSTEM_PROMPT},
            {"role": "user", "content": prompt}
        ], model=model, temperature=0.1, response_format="json")

        result = extract_json(response)
        if result is None:
            # Retry once — sometimes the LLM needs another try
            time.sleep(1)
            response = llm_chat([
                {"role": "system", "content": EVENT_TAG_SYSTEM_PROMPT},
                {"role": "user", "content": prompt}
            ], model=model, temperature=0.1, response_format="json")
            result = extract_json(response)
        
        if result is None:
            return {
                "date": date_str, 
                "status": "error", 
                "reason": "invalid JSON response",
                "raw_response": response[:500]
            }
        
        # Normalize event entries — model sometimes uses "event" instead of "summary"
        normalized_events = []
        for ev in result.get("events", []):
            if isinstance(ev, str):
                normalized_events.append({"time": "??", "summary": ev, "importance": "medium"})
                continue
            if not isinstance(ev, dict):
                continue
            if "event" in ev and "summary" not in ev:
                ev["summary"] = ev.pop("event")
            if "importance" not in ev:
                ev["importance"] = "medium"
            normalized_events.append(ev)
        result["events"] = normalized_events
        
        # Add metadata
        result["date"] = date_str
        result["model"] = model
        result["tagged_at"] = datetime.now().isoformat()
        
        # Write events.json
        events_path.write_text(
            json.dumps(result, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        
        # Update metadata.json
        metadata_path = date_dir / "metadata.json"
        if metadata_path.exists():
            with open(metadata_path, encoding="utf-8") as f:
                metadata = json.load(f)
            metadata["event_tags"] = result.get("topics", [])
            metadata["daily_summary"] = result.get("daily_summary")
            metadata_path.write_text(
                json.dumps(metadata, ensure_ascii=False, indent=2),
                encoding="utf-8"
            )
        
        return {"date": date_str, "status": "ok"}
    
    except Exception as e:
        return {"date": date_str, "status": "error", "reason": str(e)}


def tag_events(output_dir: Path, model: str = DEFAULT_MODEL, workers: int = MAX_WORKERS):
    """Tag events for all date folders using parallel workers."""
    
    # Collect all date directories
    date_dirs = sorted([
        d for d in output_dir.iterdir()
        if d.is_dir() and re.match(r"\d{4}-\d{2}-\d{2}$", d.name)
    ])
    
    # Count how many already done (for resume)
    already_done = sum(1 for d in date_dirs if (d / "events.json").exists())
    remaining = len(date_dirs) - already_done
    
    print(f"\n[Phase 2a] Event tagging — {len(date_dirs)} days total, "
          f"{already_done} already done, {remaining} remaining")
    print(f"  Model: {model}")
    print(f"  Workers: {workers}")
    
    if remaining == 0:
        print("  All days already tagged. Skipping.")
        return
    
    start_time = time.time()
    completed = 0
    errors = 0
    skipped = 0
    tag_errors = []
    
    with ThreadPoolExecutor(max_workers=workers) as executor:
        # Only submit dates that haven't been tagged yet
        to_process = [d for d in date_dirs if not (d / "events.json").exists()]
        futures = {
            executor.submit(tag_single_date, d, model): d.name
            for d in to_process
        }
        
        for future in as_completed(futures):
            date_str = futures[future]
            try:
                result = future.result()
                if result["status"] == "ok":
                    completed += 1
                elif result["status"] == "skipped":
                    skipped += 1
                else:
                    errors += 1
                    tag_errors.append(result)
                
                total_processed = completed + errors
                if total_processed % 25 == 0 or total_processed == len(to_process):
                    elapsed = time.time() - start_time
                    rate = completed / elapsed if elapsed > 0 and completed > 0 else 0
                    eta = (len(to_process) - total_processed) / rate if rate > 0 else 0
                    print(f"  Progress: {total_processed}/{len(to_process)} "
                          f"({completed} tagged, {errors} errors) "
                          f"[{elapsed:.0f}s elapsed, ~{eta:.0f}s remaining]")
            except Exception as e:
                errors += 1
                tag_errors.append({"date": date_str, "status": "error", "reason": str(e)})
    
    elapsed = time.time() - start_time
    print(f"\n  Event tagging complete: {completed} tagged, {skipped} skipped, "
          f"{errors} errors in {elapsed:.1f}s")
    
    # Write tagging errors if any
    if tag_errors:
        errors_path = output_dir / "tag_errors.json"
        errors_path.write_text(
            json.dumps(tag_errors, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        print("  Errors saved to tag_errors.json")


def _find_candidate_dates(text: str, date_summaries: list, top_n: int = 50) -> list:
    """Find the most relevant date summaries for a given text using keyword overlap.
    Returns up to top_n candidate summaries sorted by relevance score."""
    # Extract meaningful words from the input text (lowercase, 3+ chars, no stopwords)
    stopwords = {
        "the", "and", "that", "this", "with", "have", "has", "had", "was", "were",
        "are", "been", "being", "will", "would", "could", "should", "shall",
        "can", "may", "might", "just", "also", "very", "really", "about", "like",
        "from", "into", "than", "then", "them", "they", "their", "there", "what",
        "when", "where", "which", "while", "who", "whom", "whose", "how", "not",
        "but", "for", "nor", "yet", "both", "each", "some", "any", "all",
        "more", "most", "other", "over", "such", "only", "same", "still",
        "going", "said", "know", "think", "want", "right", "well", "even",
        "back", "yeah", "okay", "don", "didn", "doesn", "isn", "wasn",
        "you", "your", "she", "her", "him", "his", "its"
    }
    
    words = set()
    for w in re.findall(r"[a-zA-Z]{3,}", text.lower()):
        if w not in stopwords:
            words.add(w)
    
    if not words:
        return date_summaries[:top_n]
    
    # Score each date summary by keyword overlap
    scored = []
    for ds in date_summaries:
        blob = " ".join([
            ds.get("summary", ""),
            " ".join(ds.get("topics", [])),
            str(ds.get("emotional_tone", "")),
            " ".join(ds.get("people_mentioned", []))
        ]).lower()
        
        summary_words = set(re.findall(r"[a-zA-Z]{3,}", blob))
        overlap = len(words & summary_words)
        if overlap > 0:
            scored.append((overlap, ds))
    
    # Sort by overlap descending, take top_n
    scored.sort(key=lambda x: x[0], reverse=True)
    candidates = [s[1] for s in scored[:top_n]]
    
    # If we didn't find enough candidates, pad with recent dates
    if len(candidates) < top_n:
        seen = {c["date"] for c in candidates}
        for ds in date_summaries:
            if ds["date"] not in seen:
                candidates.append(ds)
                if len(candidates) >= top_n:
                    break
    
    return candidates


def match_transcripts(output_dir: Path, model: str = DEFAULT_MODEL):
    """Match transcripts to dates using event-tagged date summaries."""
    
    transcript_index_path = output_dir / "transcript_index.json"
    if not transcript_index_path.exists():
        print("\n[Phase 2b] Transcript matching — skipped (no transcript_index.json)")
        return
    
    with open(transcript_index_path, encoding="utf-8") as f:
        transcript_index = json.load(f)
    
    transcripts = transcript_index.get("transcripts", [])
    print(f"\n[Phase 2b] Transcript matching — {len(transcripts)} transcripts")
    
    # Build date summaries from tagged events
    date_summaries = []
    date_dirs = sorted([
        d for d in output_dir.iterdir()
        if d.is_dir() and re.match(r"\d{4}-\d{2}-\d{2}$", d.name)
    ])
    
    for d in date_dirs:
        events_path = d / "events.json"
        if events_path.exists():
            with open(events_path, encoding="utf-8") as f:
                ev = json.load(f)
            summary = ev.get("daily_summary", "")
            topics = ev.get("topics", [])
            if summary or topics:
                date_summaries.append({
                    "date": d.name,
                    "summary": summary,
                    "topics": topics,
                    "emotional_tone": ev.get("emotional_tone", ""),
                    "people_mentioned": ev.get("people_mentioned", [])
                })
    
    if not date_summaries:
        print("  No event-tagged dates found. Run event tagging first.")
        return
    
    for i, transcript in enumerate(transcripts):
        print(f"  Matching transcript {i+1}/{len(transcripts)}: {transcript['filename']}")
        
        content = transcript.get("content", "")
        if not content:
            print("    Skipped — empty content")
            continue
        
        # Truncate transcript if very long
        if len(content) > 8000:
            content = content[:8000] + "\n... (truncated)"
        
        # Extract keywords from transcript for filtering
        candidates = _find_candidate_dates(content, date_summaries, top_n=50)
        summaries_text = "\n".join(
            f"[{s['date']}] Topics: {', '.join(s['topics'])} | Tone: {s['emotional_tone']} | {s['summary']}"
            for s in candidates
        )
        print(f"    Narrowed to {len(candidates)} candidate dates")
        
        prompt = (
            f"Transcript filename: {transcript['filename']}\n\n"
            f"<transcript>\n{content}\n</transcript>\n\n"
            f"Candidate date summaries:\n{summaries_text}\n\n"
            f"Return ONLY the JSON object."
        )
        
        try:
            response = llm_chat([
                {"role": "system", "content": TRANSCRIPT_MATCH_SYSTEM_PROMPT},
                {"role": "user", "content": prompt}
            ], model=model, temperature=0.1, response_format="json")
            
            result = extract_json(response)
            if result:
                transcript["matched_dates"] = result.get("matched_dates", [])
                transcript["match_confidence"] = result.get("confidence")
                transcript["match_reasoning"] = result.get("reasoning")
                print(f"    Matched to: {result.get('matched_dates', [])} "
                      f"(confidence: {result.get('confidence', '?')})")
                
                # Update metadata.json in matched date folders
                for matched_date in result.get("matched_dates", []):
                    meta_path = output_dir / matched_date / "metadata.json"
                    if meta_path.exists():
                        with open(meta_path, encoding="utf-8") as f:
                            meta = json.load(f)
                        if transcript["filename"] not in meta.get("matched_transcripts", []):
                            meta.setdefault("matched_transcripts", []).append(transcript["filename"])
                            meta_path.write_text(
                                json.dumps(meta, ensure_ascii=False, indent=2),
                                encoding="utf-8"
                            )
            else:
                print("    Failed — invalid JSON response")
        except Exception as e:
            print(f"    Error: {e}")
    
    # Write updated transcript index
    transcript_index["transcripts"] = transcripts
    transcript_index["matched_at"] = datetime.now().isoformat()
    transcript_index_path.write_text(
        json.dumps(transcript_index, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
    print("  Updated transcript_index.json")


def match_observer(output_dir: Path, model: str = DEFAULT_MODEL, workers: int = MAX_WORKERS):
    """Match observer/AI exchanges to dates using event-tagged summaries."""
    
    observer_index_path = output_dir / "observer_index.json"
    if not observer_index_path.exists():
        print("\n[Phase 2c] Observer matching — skipped (no observer_index.json)")
        return
    
    with open(observer_index_path, encoding="utf-8") as f:
        observer_index = json.load(f)
    
    exchanges = observer_index.get("exchanges", [])
    # Only match user exchanges (assistant responses are derivative)
    user_exchanges = [e for e in exchanges if e["speaker"] == "user"]
    
    print(f"\n[Phase 2c] Observer exchange matching — {len(user_exchanges)} user exchanges")
    
    # Build date summaries
    date_summaries = []
    date_dirs = sorted([
        d for d in output_dir.iterdir()
        if d.is_dir() and re.match(r"\d{4}-\d{2}-\d{2}$", d.name)
    ])
    
    for d in date_dirs:
        events_path = d / "events.json"
        if events_path.exists():
            with open(events_path, encoding="utf-8") as f:
                ev = json.load(f)
            summary = ev.get("daily_summary", "")
            topics = ev.get("topics", [])
            if summary or topics:
                date_summaries.append({
                    "date": d.name,
                    "summary": summary,
                    "topics": topics
                })
    
    if not date_summaries:
        print("  No event-tagged dates found. Run event tagging first.")
        return
    
    def match_single_exchange(exchange):
        content = exchange.get("content", "").strip()
        if not content or len(content) < 30:
            return exchange  # Too short to match meaningfully
        
        # Truncate if very long
        if len(content) > 4000:
            content = content[:4000] + "\n... (truncated)"
        
        # Filter to relevant candidate dates
        candidates = _find_candidate_dates(content, date_summaries, top_n=50)
        summaries_text = "\n".join(
            f"[{s['date']}] Topics: {', '.join(s['topics'])} | {s['summary']}"
            for s in candidates
        )
        
        prompt = (
            f"Exchange ID: {exchange['id']}\n\n"
            f"<exchange>\n{content}\n</exchange>\n\n"
            f"Candidate date summaries:\n{summaries_text}\n\n"
            f"Return ONLY the JSON object."
        )
        
        try:
            response = llm_chat([
                {"role": "system", "content": OBSERVER_MATCH_SYSTEM_PROMPT},
                {"role": "user", "content": prompt}
            ], model=model, temperature=0.1, response_format="json")
            
            result = extract_json(response)
            if result:
                exchange["matched_dates"] = result.get("matched_dates", [])
                exchange["match_confidence"] = result.get("confidence")
        except Exception:
            pass  # Leave unmatched
        
        return exchange
    
    start_time = time.time()
    matched_count = 0
    
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(match_single_exchange, e): e["id"]
            for e in user_exchanges
        }
        
        for future in as_completed(futures):
            eid = futures[future]
            try:
                result = future.result()
                if result.get("matched_dates"):
                    matched_count += 1
                
                # Update the exchange in the full list
                for ex in exchanges:
                    if ex["id"] == result["id"]:
                        ex.update(result)
                        break
                
                processed = sum(1 for f in futures if f.done())
                if processed % 20 == 0 or processed == len(user_exchanges):
                    elapsed = time.time() - start_time
                    print(f"  Progress: {processed}/{len(user_exchanges)} "
                          f"({matched_count} matched) [{elapsed:.0f}s elapsed]")
            except Exception:
                pass
    
    elapsed = time.time() - start_time
    print(f"  Observer matching complete: {matched_count}/{len(user_exchanges)} "
          f"matched in {elapsed:.1f}s")
    
    # Update metadata.json for matched dates
    for ex in exchanges:
        for matched_date in ex.get("matched_dates", []):
            meta_path = output_dir / matched_date / "metadata.json"
            if meta_path.exists():
                with open(meta_path, encoding="utf-8") as f:
                    meta = json.load(f)
                seg_id = f"observer_exchange_{ex['id']}"
                if seg_id not in meta.get("matched_observer_segments", []):
                    meta.setdefault("matched_observer_segments", []).append(seg_id)
                    meta_path.write_text(
                        json.dumps(meta, ensure_ascii=False, indent=2),
                        encoding="utf-8"
                    )
    
    # Write updated observer index
    observer_index["exchanges"] = exchanges
    observer_index["matched_at"] = datetime.now().isoformat()
    observer_index_path.write_text(
        json.dumps(observer_index, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
    print("  Updated observer_index.json")


# ---------------------------------------------------------------------------
# Master index builder
# ---------------------------------------------------------------------------

def build_master_index(
    output_dir: Path,
    stats: dict,
    transcript_count: int,
    observer_exchange_count: int,
    parse_errors: list
) -> dict:
    """Build and write timeline_index.json — the master index of everything."""
    
    index = {
        "generated_at": datetime.now().isoformat(),
        "source_workspace": str(output_dir.parent),
        "output_directory": str(output_dir),
        "date_range": stats["date_range"],
        "total_days": stats["total_days"],
        "total_messages": stats["total_messages"],
        "total_transcripts": transcript_count,
        "total_observer_exchanges": observer_exchange_count,
        "parse_error_count": len(parse_errors),
        "dates": stats["dates"],
        "indexes": {
            "transcript_index": "transcript_index.json",
            "observer_index": "observer_index.json",
            "parse_errors": "parse_errors.json"
        },
        "phase2": {
            "status": "not_started",
            "llm_endpoint": LLM_ENDPOINT,
            "default_model": DEFAULT_MODEL,
            "event_tagging": "pending",
            "transcript_matching": "pending",
            "observer_matching": "pending"
        }
    }
    
    index_path = output_dir / "timeline_index.json"
    index_path.write_text(
        json.dumps(index, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
    
    return index


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Organize text messages, transcripts, and observer/AI conversations "
                    "into a date-folder timeline."
    )
    parser.add_argument(
        "--source-dir",
        type=Path,
        default=None,
        help="Root directory containing 'Text Messages/', 'Transcripts/', and "
             "'Observer and AI Assistant discussing events Async/' folders. "
             "Defaults to the raw inputs directory (corpus_root().parent/'raw')."
    )
    parser.add_argument(
        "--messages-file",
        type=Path,
        default=None,
        help="Path to the exported text-messages file. "
             "Defaults to <source-dir>/Text Messages/messages.txt."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Output directory for organized date folders. Defaults to corpus_root()."
    )
    parser.add_argument(
        "--tag",
        action="store_true",
        help="[Phase 2] Run event tagging via the configured LLM endpoint."
    )
    parser.add_argument(
        "--model",
        type=str,
        default=DEFAULT_MODEL,
        help=f"LLM model for Phase 2 tagging. Default: {DEFAULT_MODEL}"
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=MAX_WORKERS,
        help=f"Number of parallel workers for Phase 2. Default: {MAX_WORKERS}"
    )
    parser.add_argument(
        "--tag-only",
        action="store_true",
        help="Skip Phase 1 (parsing) and only run Phase 2 (tagging). "
             "Use when Phase 1 is already done."
    )
    
    args = parser.parse_args()

    # Resolve source directory — defaults to the raw inputs directory.
    if args.source_dir:
        source_dir = args.source_dir.resolve()
    else:
        source_dir = (corpus_root().parent / "raw").resolve()

    # Resolve output directory — defaults to the organized corpus.
    if args.output_dir:
        output_dir = args.output_dir.resolve()
    else:
        output_dir = corpus_root().resolve()

    # Source paths
    if args.messages_file:
        messages_file = args.messages_file.resolve()
    else:
        messages_file = source_dir / "Text Messages" / "messages.txt"
    transcripts_dir = source_dir / "Transcripts"
    observer_file = (
        source_dir
        / "Observer and AI Assistant discussing events Async"
        / "Observer and AI Assistant discussing events Async.txt"
    )
    
    print("=" * 65)
    print("  Timeline Organizer — Phase 1")
    print("=" * 65)
    print(f"  Source:  {source_dir}")
    print(f"  Output:  {output_dir}")
    print()
    
    # Validate source files exist
    if not args.tag_only:
        missing = []
        if not messages_file.exists():
            missing.append(f"  Messages: {messages_file}")
        if not transcripts_dir.exists():
            missing.append(f"  Transcripts: {transcripts_dir}")
        if not observer_file.exists():
            missing.append(f"  Observer: {observer_file}")
        
        if missing:
            print("ERROR: Missing source files:")
            for m in missing:
                print(m)
            sys.exit(1)
    
    # Create output directory
    output_dir.mkdir(parents=True, exist_ok=True)
    
    # Track stats for summary
    stats = None
    transcripts = []
    exchanges = []
    parse_errors = []
    
    if not args.tag_only:
        # -------------------------------------------------------------------
        # Step 1: Parse text messages
        # -------------------------------------------------------------------
        print("[1/5] Parsing text messages...")
        messages_by_date, parse_errors = parse_messages(messages_file)
        
        # -------------------------------------------------------------------
        # Step 2: Create date folders + write JSON
        # -------------------------------------------------------------------
        print("\n[2/5] Creating date folders and writing messages.json + metadata.json...")
        stats = write_date_folders(messages_by_date, output_dir)
        print(f"  Created {stats['total_days']:,} date folders with "
              f"{stats['total_messages']:,} total messages")
        print(f"  Date range: {stats['date_range']['first']} → {stats['date_range']['last']}")
        
        # -------------------------------------------------------------------
        # Step 3: Index transcripts
        # -------------------------------------------------------------------
        print("\n[3/5] Indexing transcripts...")
        transcripts = parse_transcripts(transcripts_dir)
        
        transcript_index = {
            "generated_at": datetime.now().isoformat(),
            "transcript_count": len(transcripts),
            "transcripts": transcripts
        }
        
        transcript_index_path = output_dir / "transcript_index.json"
        transcript_index_path.write_text(
            json.dumps(transcript_index, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        print(f"  Wrote {transcript_index_path.name} ({len(transcripts)} transcripts)")
        
        # -------------------------------------------------------------------
        # Step 4: Index observer/AI conversation
        # -------------------------------------------------------------------
        print("\n[4/5] Indexing observer/AI assistant conversation...")
        exchanges = parse_observer_ai(observer_file)
        
        observer_index = {
            "generated_at": datetime.now().isoformat(),
            "source_file": str(observer_file),
            "exchange_count": len(exchanges),
            "exchanges": exchanges
        }
        
        observer_index_path = output_dir / "observer_index.json"
        observer_index_path.write_text(
            json.dumps(observer_index, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        print(f"  Wrote {observer_index_path.name} ({len(exchanges)} exchanges)")
        
        # -------------------------------------------------------------------
        # Step 5: Build master index + write parse errors
        # -------------------------------------------------------------------
        print("\n[5/5] Building master index...")
        
        errors_path = output_dir / "parse_errors.json"
        errors_path.write_text(
            json.dumps(parse_errors, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        
        master_index = build_master_index(
            output_dir, stats, len(transcripts), len(exchanges), parse_errors
        )
        
        print("  Wrote timeline_index.json")
        if parse_errors:
            print(f"  Wrote parse_errors.json ({len(parse_errors)} errors)")
    else:
        print("  Skipping Phase 1 (--tag-only mode)")
    
    # -----------------------------------------------------------------------
    # Phase 2 (if requested)
    # -----------------------------------------------------------------------
    if args.tag or args.tag_only:
        print()
        print("=" * 65)
        print("  Timeline Organizer — Phase 2 (LLM Event Tagging)")
        print("=" * 65)

        # Verify the LLM endpoint is reachable
        try:
            test_req = urllib.request.Request(
                f"{OLLAMA_ENDPOINT}/api/tags", method="GET"
            )
            with urllib.request.urlopen(test_req, timeout=5) as resp:
                llm_models = json.loads(resp.read().decode("utf-8"))
                print(f"  LLM endpoint connected — {len(llm_models.get('models', []))} models available")
        except Exception as e:
            print(f"  ERROR: Cannot reach LLM endpoint at {OLLAMA_ENDPOINT}: {e}")
            print("  Make sure the configured inference endpoint is running and reachable.")
            sys.exit(1)
        
        tag_events(output_dir, args.model, args.workers)
        match_transcripts(output_dir, args.model)
        match_observer(output_dir, args.model, args.workers)
        
        # Update master index
        index_path = output_dir / "timeline_index.json"
        if index_path.exists():
            with open(index_path, encoding="utf-8") as f:
                master = json.load(f)
            master["phase2"] = {
                "status": "completed",
                "completed_at": datetime.now().isoformat(),
                "llm_endpoint": LLM_ENDPOINT,
                "model_used": args.model,
                "workers": args.workers
            }
            index_path.write_text(
                json.dumps(master, ensure_ascii=False, indent=2),
                encoding="utf-8"
            )
    
    # -----------------------------------------------------------------------
    # Summary
    # -----------------------------------------------------------------------
    print()
    print("=" * 65)
    print("  DONE")
    print("=" * 65)
    if stats:
        print(f"  📁 {stats['total_days']:,} date folders")
        print(f"  💬 {stats['total_messages']:,} messages organized")
        print(f"  🎙️  {len(transcripts)} transcripts indexed")
        print(f"  🤖 {len(exchanges)} observer/AI exchanges indexed")
        if parse_errors:
            print(f"  ⚠️  {len(parse_errors)} parse errors (see parse_errors.json)")
    print(f"\n  Output: {output_dir}")
    if not (args.tag or args.tag_only):
        print("\n  Next step: Run with --tag for Phase 2 (LLM event tagging)")
        print("  Or: Run with --tag-only to skip Phase 1 re-parsing")
    print()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nInterrupted by user.")
    except Exception as e:
        import traceback
        print(f"\n*** FATAL ERROR: {e}")
        traceback.print_exc()
