# -*- coding: utf-8 -*-
"""Ingest stage — Step 9: Build the master enrichment_index.json manifest.

Produces a single file summarizing the enrichment state of every date folder,
plus aggregate statistics across the entire corpus.

Party keys consumed from events.json: party_a = counterparty (inbound,
direction 'from'); party_b = primary side (outbound, direction 'to').

Usage:
    python step9_build_enrichment_index.py [--corpus-dir DIR]

Defaults:
    --corpus-dir  = corpus_root() from config
"""
import argparse
import json
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root, party_name

PARTY_KEYS = ["party_a", "party_b"]


def main():
    parser = argparse.ArgumentParser(
        description="Build the master enrichment_index.json manifest."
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
                    if d.is_dir() and re.match(r"\d{4}-\d{2}-\d{2}$", d.name)])

    print(f"Scanning {len(dates)} date folders...")

    date_entries = []
    # Aggregate counters
    total_messages = 0
    total_sym_events = 0
    total_sym_threads = 0
    total_psy_annotations = 0
    total_observer = 0
    total_transcripts = 0
    total_llm_scored = 0
    total_latency_pairs = 0
    total_windows = 0

    # Construct score accumulators
    construct_scores = defaultdict(lambda: defaultdict(list))
    attachment_counts = defaultdict(lambda: Counter())
    comm_style_counts = defaultdict(lambda: Counter())
    gottman_counter = Counter()
    warmth_scores = []
    conflict_scores = []
    initiator_counts = Counter()

    for date in dates:
        folder = organized / date
        ep = folder / "events.json"
        mp = folder / "messages.json"

        entry = {"date": date, "layers": []}

        # Messages
        msg_count = 0
        if mp.exists():
            with open(mp, "r", encoding="utf-8") as f:
                mdata = json.load(f)
            if isinstance(mdata, dict):
                msg_count = mdata.get("message_count", len(mdata.get("messages", [])))
            elif isinstance(mdata, list):
                msg_count = len(mdata)
        entry["message_count"] = msg_count
        total_messages += msg_count

        if not ep.exists():
            date_entries.append(entry)
            continue

        with open(ep, "r", encoding="utf-8") as f:
            ev = json.load(f)

        # Structured Events
        sym_events = ev.get("sym_events", [])
        if sym_events:
            entry["layers"].append("sym_events")
            entry["sym_event_count"] = len(sym_events)
            total_sym_events += len(sym_events)

        # Threads
        sym_threads = ev.get("sym_threads", [])
        if sym_threads:
            entry["layers"].append("sym_threads")
            entry["sym_thread_count"] = len(sym_threads)
            total_sym_threads += len(sym_threads)

        # Temporal Windows
        tw = ev.get("temporal_windows", [])
        if tw:
            entry["layers"].append("temporal_windows")
            entry["window_types"] = [w["type"] for w in tw]
            total_windows += len(tw)

        # Psychological Annotations
        psy = ev.get("psy_annotations", [])
        if psy:
            entry["layers"].append("psy_annotations")
            entry["psy_annotation_count"] = len(psy)
            total_psy_annotations += len(psy)

        # Latency Metrics
        lm = ev.get("latency_metrics", {})
        if lm and lm.get("response_pairs", 0) > 0:
            entry["layers"].append("latency_metrics")
            entry["response_pairs"] = lm["response_pairs"]
            total_latency_pairs += lm["response_pairs"]
            initiator_counts[lm.get("initiator", "?")] += 1

        # Observer
        oms = ev.get("observer_matches", [])
        if oms:
            entry["layers"].append("observer")
            entry["observer_count"] = len(oms)
            total_observer += len(oms)

        # Transcripts
        tm = ev.get("transcript_matches", [])
        if tm:
            entry["layers"].append("transcripts")
            entry["transcript_count"] = len(tm)
            total_transcripts += len(tm)

        # LLM Constructs
        llm = ev.get("llm_constructs", {})
        if llm and "party_b" in llm and llm.get("status") != "skipped":
            entry["layers"].append("llm_constructs")
            total_llm_scored += 1

            warmth = llm.get("warmth_level")
            conflict = llm.get("conflict_intensity")
            if isinstance(warmth, (int, float)):
                warmth_scores.append(warmth)
            if isinstance(conflict, (int, float)):
                conflict_scores.append(conflict)

            for gi in llm.get("gottman_indicators", []):
                gottman_counter[gi] += 1

            for person in PARTY_KEYS:
                pd = llm.get(person, {})
                for c in ["validation", "autonomy_support", "pursuit_restraint",
                           "privacy_respect", "collaborative_problem_solving"]:
                    val = pd.get(c, {})
                    if isinstance(val, dict):
                        s = val.get("score")
                        if isinstance(s, (int, float)):
                            construct_scores[person][c].append(s)
                    elif isinstance(val, (int, float)):
                        construct_scores[person][c].append(val)

                att = pd.get("attachment_signal", "")
                if att:
                    attachment_counts[person][att] += 1
                cs = pd.get("communication_style", "")
                if cs:
                    comm_style_counts[person][cs] += 1

        date_entries.append(entry)

    # Build aggregate stats
    def safe_avg(arr):
        return round(sum(arr) / len(arr), 3) if arr else None

    construct_summary = {}
    for person in PARTY_KEYS:
        construct_summary[person] = {}
        for c, scores in construct_scores[person].items():
            construct_summary[person][c] = {
                "mean": safe_avg(scores),
                "count": len(scores),
                "min": min(scores) if scores else None,
                "max": max(scores) if scores else None,
            }
        construct_summary[person]["attachment_distribution"] = dict(attachment_counts[person])
        construct_summary[person]["communication_style_distribution"] = dict(comm_style_counts[person])

    index = {
        "generated_at": datetime.now().isoformat(),
        "total_dates": len(dates),
        "date_range": {"start": dates[0], "end": dates[-1]} if dates else {},
        "aggregate_stats": {
            "total_messages": total_messages,
            "total_sym_events": total_sym_events,
            "total_sym_threads_refs": total_sym_threads,
            "total_psy_annotations": total_psy_annotations,
            "total_observer_exchanges": total_observer,
            "total_transcripts": total_transcripts,
            "total_latency_pairs": total_latency_pairs,
            "total_temporal_window_days": total_windows,
            "total_llm_scored": total_llm_scored,
        },
        "layer_coverage": {
            "sym_events": sum(1 for e in date_entries if "sym_events" in e.get("layers", [])),
            "sym_threads": sum(1 for e in date_entries if "sym_threads" in e.get("layers", [])),
            "temporal_windows": sum(1 for e in date_entries if "temporal_windows" in e.get("layers", [])),
            "psy_annotations": sum(1 for e in date_entries if "psy_annotations" in e.get("layers", [])),
            "latency_metrics": sum(1 for e in date_entries if "latency_metrics" in e.get("layers", [])),
            "observer": sum(1 for e in date_entries if "observer" in e.get("layers", [])),
            "transcripts": sum(1 for e in date_entries if "transcripts" in e.get("layers", [])),
            "llm_constructs": sum(1 for e in date_entries if "llm_constructs" in e.get("layers", [])),
        },
        "behavioral_summary": {
            "construct_averages": construct_summary,
            "warmth_avg": safe_avg(warmth_scores),
            "conflict_avg": safe_avg(conflict_scores),
            "gottman_frequency": dict(gottman_counter.most_common()),
            "conversation_initiator": dict(initiator_counts),
        },
        "dates": date_entries,
    }

    out_path = organized / "enrichment_index.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(index, f, indent=2, ensure_ascii=False)

    print(f"\nWrote {out_path}")
    print(f"Total dates: {len(dates)}")
    print(f"Messages: {total_messages:,}")
    print(f"Structured events: {total_sym_events}")
    print(f"Thread refs: {total_sym_threads}")
    print(f"Temporal window days: {total_windows}")
    print(f"Psychological annotations: {total_psy_annotations}")
    print(f"Latency pairs: {total_latency_pairs:,}")
    print(f"Observer exchanges: {total_observer}")
    print(f"Transcripts: {total_transcripts}")
    print(f"LLM scored dates: {total_llm_scored}")
    print("\nLayer coverage:")
    for layer, count in index["layer_coverage"].items():
        pct = count / len(dates) * 100 if dates else 0
        print(f"  {layer}: {count}/{len(dates)} ({pct:.1f}%)")

    for person in PARTY_KEYS:
        summary = construct_summary.get(person)
        if summary:
            print(f"\n{party_name(person)} construct averages:")
            for c, stats in summary.items():
                if isinstance(stats, dict) and "mean" in stats:
                    print(f"  {c}: {stats['mean']}")


if __name__ == "__main__":
    main()
