"""Comprehensive audit of organized timeline data quality.

Scans the date-keyed corpus, checks events.json coverage and schema, and
reports topic/tone/event statistics for the two-party message history.
"""
import json
import re
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root

output_dir = corpus_root()

# 1. Count all date folders
date_dirs = sorted([
    d for d in output_dir.iterdir()
    if d.is_dir() and re.match(r"\d{4}-\d{2}-\d{2}$", d.name)
])
print("=== DATA AUDIT ===")
print(f"\nDate folders: {len(date_dirs)}")

# 2. Check events.json coverage
has_events = []
missing_events = []
for d in date_dirs:
    if (d / "events.json").exists():
        has_events.append(d.name)
    else:
        missing_events.append(d.name)
print(f"Events tagged: {len(has_events)}/{len(date_dirs)}")
if missing_events:
    print(f"  Missing events.json: {missing_events}")

# 3. Quality check: sample events.json files across the timeline
sample_dates = [date_dirs[0].name, date_dirs[len(date_dirs)//4].name, 
                date_dirs[len(date_dirs)//2].name, date_dirs[3*len(date_dirs)//4].name,
                date_dirs[-1].name]
print("\n--- Sample quality checks ---")
schema_issues = Counter()
all_topics = []
all_tones = []
event_counts = []
for d in date_dirs:
    ep = d / "events.json"
    if not ep.exists():
        continue
    try:
        ev = json.load(open(ep, encoding="utf-8"))
    except json.JSONDecodeError:
        schema_issues["corrupt_json"] += 1
        continue
    
    # Check required keys
    for key in ["events", "topics", "emotional_tone", "daily_summary"]:
        if key not in ev:
            schema_issues[f"missing_{key}"] += 1
    
    # Check events structure
    events = ev.get("events", [])
    event_counts.append(len(events))
    for e in events:
        if isinstance(e, str):
            schema_issues["event_is_string"] += 1
        elif isinstance(e, dict):
            if "summary" not in e and "event" not in e:
                schema_issues["event_no_summary"] += 1
            if "time" not in e:
                schema_issues["event_no_time"] += 1
    
    # Collect topics and tones
    topics = ev.get("topics", [])
    if isinstance(topics, list):
        all_topics.extend(topics)
    tone = ev.get("emotional_tone", "")
    if tone:
        all_tones.append(str(tone)[:50])
    
    if d.name in sample_dates:
        print(f"\n  [{d.name}] events={len(events)}, topics={topics}, tone={tone}")
        print(f"    summary: {str(ev.get('daily_summary', ''))[:120]}")

print(f"\n--- Schema issues across all {len(has_events)} tagged dates ---")
if schema_issues:
    for issue, count in schema_issues.most_common():
        print(f"  {issue}: {count}")
else:
    print("  None found!")

print("\n--- Event statistics ---")
if event_counts:
    print(f"  Total events: {sum(event_counts)}")
    print(f"  Avg events/day: {sum(event_counts)/len(event_counts):.1f}")
    print(f"  Max events in a day: {max(event_counts)}")
    print(f"  Days with 0 events: {sum(1 for c in event_counts if c == 0)}")

# 4. Check transcript index
print("\n--- Transcript matching status ---")
ti_path = output_dir / "transcript_index.json"
if ti_path.exists():
    ti = json.load(open(ti_path, encoding="utf-8"))
    for t in ti.get("transcripts", []):
        matched = t.get("matched_dates", [])
        conf = t.get("match_confidence", "none")
        print(f"  {t['filename']}: matched={matched}, confidence={conf}")
else:
    print("  No transcript_index.json")

# 5. Check observer index
print("\n--- Observer matching status ---")
oi_path = output_dir / "observer_index.json"
if oi_path.exists():
    oi = json.load(open(oi_path, encoding="utf-8"))
    exchanges = oi.get("exchanges", [])
    matched = sum(1 for e in exchanges if e.get("matched_dates"))
    print(f"  Total exchanges: {len(exchanges)}")
    print(f"  Matched: {matched}/{len(exchanges)}")
    if matched > 0:
        for e in exchanges:
            if e.get("matched_dates"):
                print(f"    Exchange {e.get('index', '?')}: -> {e['matched_dates']}")
else:
    print("  No observer_index.json")

# 6. Top topics
print("\n--- Top 20 topics ---")
topic_counts = Counter(all_topics)
for topic, count in topic_counts.most_common(20):
    print(f"  {count:4d}x  {topic}")

print(f"\nTotal unique topics: {len(topic_counts)}")
