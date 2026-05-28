r"""
Repair Event Extractor
======================
Processes every dated events.json file to build the canonical repair_events.csv.

Data sources per date:
  - pass3.repairs       -> repair type, initiator, success, trigger/repair indices
  - pass3.valence       -> per-message valence (integer -2..+2) for before/after
  - pass4.emotion_granular -> per-message valence (11-point, -5..+5) as fallback
  - pass3.escalations   -> context for what triggered the repair

Output: <corpus_root>/_synthesis/repair_events.csv
Fields: date, repair_index, repair_type, initiator, target_response,
        conversation_position, valence_before, valence_after,
        escalation_context, valence_source

Stage of the ThreadTrace Correspondence Intelligence pipeline.
"""
import csv
import json
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root

ORG_DIR = corpus_root()
OUT_DIR = ORG_DIR / "_synthesis"
OUT_DIR.mkdir(parents=True, exist_ok=True)

OUT_CSV = OUT_DIR / "repair_events.csv"

FIELDS = [
    "date",
    "repair_index",        # message index of the repair attempt
    "repair_type",         # apology, reassurance, humor, bid, reassurance+humor
    "initiator",           # party_a or party_b
    "target_response",     # success or failure (from Pass 3 model judgment)
    "conversation_position",  # fractional position in conversation (0.0-1.0)
    "valence_before",      # mean valence of 3 messages before trigger
    "valence_after",       # mean valence of 3 messages after repair
    "valence_delta",       # valence_after - valence_before
    "escalation_context",  # true if repair occurred during/after an escalation
    "trigger_index",       # message index that triggered the repair
    "valence_source",      # pass3_valence | pass4_emotion_granular | none
]


def build_valence_map(p3_valence, p4_emotion):
    """Build msg_index → valence lookup from best available source.
    
    Returns (dict[int, float], source_name).
    Prefers Pass 4 emotion_granular (finer scale), falls back to Pass 3 valence.
    """
    vmap = {}
    source = "none"

    # Pass 3 valence (integer -2..+2)
    if isinstance(p3_valence, list) and p3_valence:
        for v in p3_valence:
            idx = v.get("msg_index")
            val = v.get("valence")
            if idx is not None and val is not None:
                vmap[idx] = float(val)
        source = "pass3_valence"

    # Pass 4 emotion_granular overrides if available (11-point -5..+5)
    if isinstance(p4_emotion, list) and p4_emotion:
        p4map = {}
        for e in p4_emotion:
            idx = e.get("msg_index")
            val = e.get("valence")
            if idx is not None and val is not None:
                p4map[idx] = float(val)
        if p4map:
            vmap = p4map
            source = "pass4_emotion_granular"

    return vmap, source


def get_window_valence(vmap, center_idx, window=3, direction="before"):
    """Get mean valence of `window` messages before/after center_idx."""
    if direction == "before":
        indices = range(max(0, center_idx - window), center_idx)
    else:
        indices = range(center_idx + 1, center_idx + window + 1)

    vals = [vmap[i] for i in indices if i in vmap]
    if vals:
        return round(statistics.mean(vals), 3)
    return None


def build_escalation_ranges(escalations):
    """Build list of (start, end) index ranges for escalation events."""
    ranges = []
    if isinstance(escalations, list):
        for e in escalations:
            s = e.get("start_index")
            end = e.get("end_index")
            if s is not None and end is not None:
                ranges.append((s, end))
    return ranges


def in_escalation_context(repair_idx, trigger_idx, esc_ranges, margin=5):
    """Check if repair occurred within or shortly after an escalation."""
    check_idx = trigger_idx if trigger_idx is not None else repair_idx
    for s, e in esc_ranges:
        # Within escalation or within `margin` messages after
        if s <= check_idx <= e + margin:
            return True
    return False


def get_total_messages(data):
    """Estimate total message count from available data."""
    # Try pass3 valence array length
    p3v = data.get("pass3", {}).get("valence", [])
    if isinstance(p3v, list) and p3v:
        return max(v.get("msg_index", 0) for v in p3v) + 1

    # Try pass4 emotion_granular
    p4e = data.get("pass4", {}).get("emotion_granular", [])
    if isinstance(p4e, list) and p4e:
        return max(e.get("msg_index", 0) for e in p4e) + 1

    # Try pass1 speech_acts
    p1 = data.get("pass1", {}).get("speech_acts", [])
    if isinstance(p1, list) and p1:
        return len(p1)

    return None


# ── Main extraction ──────────────────────────────────────────────────────

all_rows = []
dates_processed = 0
dates_with_repairs = 0
skipped_empty = 0

for day_dir in sorted(ORG_DIR.iterdir()):
    if not day_dir.is_dir() or day_dir.name.startswith("_"):
        continue

    events_file = day_dir / "events.json"
    if not events_file.exists():
        continue

    dates_processed += 1
    date_str = day_dir.name

    data = json.loads(events_file.read_text(encoding="utf-8"))

    # Get repairs from Pass 3
    p3 = data.get("pass3", {})
    repairs = p3.get("repairs", [])
    if not isinstance(repairs, list) or not repairs:
        skipped_empty += 1
        continue

    dates_with_repairs += 1

    # Build valence lookup
    p3_valence = p3.get("valence", [])
    p4 = data.get("pass4", {})
    p4_emotion = p4.get("emotion_granular", [])
    vmap, vsource = build_valence_map(p3_valence, p4_emotion)

    # Build escalation ranges
    escalations = p3.get("escalations", [])
    esc_ranges = build_escalation_ranges(escalations)

    # Total messages for conversation position
    total_msgs = get_total_messages(data)

    for repair in repairs:
        repair_idx = repair.get("repair_index")
        trigger_idx = repair.get("trigger_index")
        # Normalize list-typed indices (e.g. [2,3,4]) to single int
        if isinstance(repair_idx, list):
            repair_idx = repair_idx[-1] if repair_idx else None
        if isinstance(trigger_idx, list):
            trigger_idx = trigger_idx[0] if trigger_idx else None
        repair_type = repair.get("type", "unknown")
        initiator = repair.get("initiator", "unknown")
        success = repair.get("success")

        # Target response
        if success is True:
            target_response = "success"
        elif success is False:
            target_response = "failure"
        else:
            target_response = "unknown"

        # Conversation position (0.0 = start, 1.0 = end)
        if repair_idx is not None and total_msgs and total_msgs > 0:
            conv_position = round(repair_idx / total_msgs, 3)
        else:
            conv_position = None

        # Valence before (around trigger) and after (around repair)
        anchor_before = trigger_idx if trigger_idx is not None else repair_idx
        valence_before = get_window_valence(vmap, anchor_before, window=3, direction="before") if anchor_before is not None else None
        valence_after = get_window_valence(vmap, repair_idx, window=3, direction="after") if repair_idx is not None else None

        # Delta
        if valence_before is not None and valence_after is not None:
            valence_delta = round(valence_after - valence_before, 3)
        else:
            valence_delta = None

        # Escalation context
        esc_context = in_escalation_context(repair_idx, trigger_idx, esc_ranges) if repair_idx is not None else False

        row = {
            "date": date_str,
            "repair_index": repair_idx,
            "repair_type": repair_type,
            "initiator": initiator,
            "target_response": target_response,
            "conversation_position": conv_position,
            "valence_before": valence_before,
            "valence_after": valence_after,
            "valence_delta": valence_delta,
            "escalation_context": esc_context,
            "trigger_index": trigger_idx,
            "valence_source": vsource,
        }
        all_rows.append(row)

# ── Write CSV ────────────────────────────────────────────────────────────

all_rows.sort(key=lambda r: (r["date"], r["repair_index"] or 0))

with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=FIELDS)
    writer.writeheader()
    writer.writerows(all_rows)

# ── Summary statistics ───────────────────────────────────────────────────

print(f"\n{'='*60}")
print("Repair Event Extraction Complete")
print(f"{'='*60}")
print(f"Dates processed:      {dates_processed}")
print(f"Dates with repairs:   {dates_with_repairs}")
print(f"Total repair events:  {len(all_rows)}")
print(f"Output:               {OUT_CSV}")
print()

# Type breakdown
from collections import Counter

type_counts = Counter(r["repair_type"] for r in all_rows)
print("Repair types:")
for t, c in type_counts.most_common():
    print(f"  {t}: {c}")

# Initiator breakdown
init_counts = Counter(r["initiator"] for r in all_rows)
print("\nInitiators:")
for i, c in init_counts.most_common():
    print(f"  {i}: {c}")

# Success rate
successes = sum(1 for r in all_rows if r["target_response"] == "success")
failures = sum(1 for r in all_rows if r["target_response"] == "failure")
print(f"\nOutcomes: {successes} success, {failures} failure, {len(all_rows) - successes - failures} unknown")
if successes + failures > 0:
    print(f"Success rate: {round(100 * successes / (successes + failures), 1)}%")

# Valence coverage
with_valence = sum(1 for r in all_rows if r["valence_before"] is not None and r["valence_after"] is not None)
print(f"\nValence coverage: {with_valence}/{len(all_rows)} ({round(100*with_valence/max(len(all_rows),1),1)}%)")

# Mean delta where available
deltas = [r["valence_delta"] for r in all_rows if r["valence_delta"] is not None]
if deltas:
    print(f"Mean valence delta: {round(statistics.mean(deltas), 3)}")
    print(f"  Positive deltas (repair helped): {sum(1 for d in deltas if d > 0)}")
    print(f"  Zero deltas: {sum(1 for d in deltas if d == 0)}")
    print(f"  Negative deltas (repair failed to shift): {sum(1 for d in deltas if d < 0)}")

# Escalation context
in_esc = sum(1 for r in all_rows if r["escalation_context"])
print(f"\nRepairs in escalation context: {in_esc}/{len(all_rows)} ({round(100*in_esc/max(len(all_rows),1),1)}%)")

# Valence source
src_counts = Counter(r["valence_source"] for r in all_rows)
print("\nValence source:")
for s, c in src_counts.most_common():
    print(f"  {s}: {c}")
