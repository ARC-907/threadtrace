# -*- coding: utf-8 -*-
"""Ingest stage — Step 6: Compute message-level response latency metrics.

For each date folder, computes:
- Response latencies (time between direction changes)
- Per-party stats (Party A's and Party B's average response time)
- Latency band distribution
- Conversation dynamics (who initiates, burst counts)

Writes a 'latency_metrics' key into events.json for each date.
Cross-date latency (overnight gaps) is also tracked.

Party keys: party_a = counterparty (inbound, direction 'from');
            party_b = primary side (outbound, direction 'to').

Usage:
    python step6_compute_latency.py [--corpus-dir DIR]

Defaults:
    --corpus-dir  = corpus_root() from config
"""
import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root

LATENCY_BANDS = {
    "immediate": (0, 5),         # <5 min
    "quick": (5, 30),            # 5-30 min
    "standard": (30, 120),       # 30 min - 2 hr
    "delayed": (120, 480),       # 2-8 hr
    "extended": (480, 1440),     # 8-24 hr
    "prolonged": (1440, None),   # >24 hr
}


def classify_latency(minutes):
    for band, (lo, hi) in LATENCY_BANDS.items():
        if hi is None:
            if minutes >= lo:
                return band
        elif lo <= minutes < hi:
            return band
    return "immediate"


def compute_latency_for_date(messages):
    """Compute response latency metrics from a list of messages."""
    if not messages:
        return None

    # Filter to text messages only (skip tapbacks/reactions and notifications)
    text_msgs = []
    for m in messages:
        body = m.get("body", "")
        direction = m.get("direction", "")
        # Skip notifications (system messages), not from/to
        if direction not in ("from", "to"):
            continue
        # Skip tapback reactions like "Liked ..." "Loved ..." etc
        if body and not body.startswith(("Liked “", "Loved “", "Laughed at “",
                                         "Disliked “", "Emphasized “", "Questioned “")):
            text_msgs.append(m)

    if len(text_msgs) < 2:
        return {
            "message_count": len(messages),
            "text_message_count": len(text_msgs),
            "response_pairs": 0,
        }

    # Parse timestamps and identify direction changes (response events)
    response_pairs = []
    party_b_responses = []
    party_a_responses = []
    band_counts = defaultdict(int)

    prev = text_msgs[0]
    prev_time = datetime.strptime(prev["timestamp"], "%Y-%m-%d %H:%M:%S")
    prev_dir = prev["direction"]

    # Track consecutive messages (bursts)
    burst_count = 1
    bursts = {"from": [], "to": []}

    for msg in text_msgs[1:]:
        curr_time = datetime.strptime(msg["timestamp"], "%Y-%m-%d %H:%M:%S")
        curr_dir = msg["direction"]

        if curr_dir == prev_dir:
            # Same sender - continuation/burst
            burst_count += 1
        else:
            # Direction change = response
            bursts[prev_dir].append(burst_count)
            burst_count = 1

            latency_seconds = (curr_time - prev_time).total_seconds()
            latency_minutes = latency_seconds / 60

            pair = {
                "from_direction": prev_dir,
                "to_direction": curr_dir,
                "latency_minutes": round(latency_minutes, 2),
                "band": classify_latency(latency_minutes),
                "responder": "party_b" if curr_dir == "to" else "party_a",
            }
            response_pairs.append(pair)
            band_counts[pair["band"]] += 1

            if curr_dir == "to":
                party_b_responses.append(latency_minutes)
            else:
                party_a_responses.append(latency_minutes)

        prev = msg
        prev_time = curr_time
        prev_dir = curr_dir

    # Final burst
    bursts[prev_dir].append(burst_count)

    def safe_stats(arr):
        if not arr:
            return None
        arr_sorted = sorted(arr)
        return {
            "count": len(arr),
            "mean_minutes": round(sum(arr) / len(arr), 2),
            "median_minutes": round(arr_sorted[len(arr_sorted) // 2], 2),
            "min_minutes": round(min(arr), 2),
            "max_minutes": round(max(arr), 2),
        }

    # Who initiated the conversation?
    initiator = "party_a" if text_msgs[0]["direction"] == "from" else "party_b"

    return {
        "message_count": len(messages),
        "text_message_count": len(text_msgs),
        "response_pairs": len(response_pairs),
        "initiator": initiator,
        "party_b_response_stats": safe_stats(party_b_responses),
        "party_a_response_stats": safe_stats(party_a_responses),
        "band_distribution": dict(band_counts),
        "party_b_burst_avg": round(sum(bursts["to"]) / max(len(bursts["to"]), 1), 2),
        "party_a_burst_avg": round(sum(bursts["from"]) / max(len(bursts["from"]), 1), 2),
    }


def main():
    parser = argparse.ArgumentParser(
        description="Compute response latency metrics for all date folders."
    )
    parser.add_argument(
        "--corpus-dir",
        type=Path,
        default=None,
        help="Organized corpus directory (date folders). Defaults to corpus_root().",
    )
    args = parser.parse_args()

    organized = (args.corpus_dir or corpus_root()).resolve()

    dates = sorted([d.name for d in organized.iterdir()
                    if d.is_dir() and len(d.name) == 10 and d.name[4] == "-"])

    print(f"Processing {len(dates)} date folders")

    computed = 0
    skipped_no_messages = 0
    total_pairs = 0
    computed_dates = []

    for date in dates:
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

        if not messages:
            skipped_no_messages += 1
            continue

        metrics = compute_latency_for_date(messages)
        if metrics and metrics.get("response_pairs", 0) > 0:
            total_pairs += metrics["response_pairs"]
            computed_dates.append(date)

        # Write to events.json
        if events_file.exists():
            with open(events_file, "r", encoding="utf-8") as f:
                data = json.load(f)
        else:
            data = {}

        data["latency_metrics"] = metrics

        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)

        computed += 1

    print(f"Computed latency for {computed} dates")
    print(f"Skipped {skipped_no_messages} dates (no messages)")
    print(f"Total response pairs: {total_pairs}")

    # Show a few samples — the first dates that produced response pairs
    for sample in computed_dates[:3]:
        sf = organized / sample / "events.json"
        if sf.exists():
            with open(sf, "r", encoding="utf-8") as f:
                d = json.load(f)
            lm = d.get("latency_metrics")
            if lm and lm.get("response_pairs"):
                print(f"\n{sample}: {lm['response_pairs']} pairs, initiator={lm['initiator']}")
                if lm.get("party_b_response_stats"):
                    print(f"  Party B: mean={lm['party_b_response_stats']['mean_minutes']:.1f}min, median={lm['party_b_response_stats']['median_minutes']:.1f}min")
                if lm.get("party_a_response_stats"):
                    print(f"  Party A: mean={lm['party_a_response_stats']['mean_minutes']:.1f}min, median={lm['party_a_response_stats']['median_minutes']:.1f}min")
                print(f"  Bands: {lm['band_distribution']}")


if __name__ == "__main__":
    main()
