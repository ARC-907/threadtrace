# -*- coding: utf-8 -*-
"""Ingest stage — Step 2: Ingest conversation threads into date folders.

Reads the SYM-format threads export (one JSON thread per line). Each thread
references events via event_id; this stage resolves event_ids to dates and
places the thread reference in every participating date folder under the
'sym_threads' key in events.json.

Usage:
    python step2_ingest_sym_threads.py [--threads-file PATH]
                                       [--events-file PATH] [--corpus-dir DIR]

Defaults:
    --threads-file  = <raw inputs>/data/threads/threads.jsonl
    --events-file   = <raw inputs>/data/events/events.jsonl
    --corpus-dir    = corpus_root() from config
"""
import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root


def event_id_to_date(event_id):
    """E-20250201-0648-0001 -> 2025-02-01"""
    parts = event_id.split("-")
    d = parts[1]
    return f"{d[:4]}-{d[4:6]}-{d[6:8]}"


def main():
    parser = argparse.ArgumentParser(
        description="Ingest conversation threads (SYM-format) into date folders."
    )
    parser.add_argument(
        "--threads-file",
        type=Path,
        default=None,
        help="SYM-format threads.jsonl file. "
             "Defaults to <raw inputs>/data/threads/threads.jsonl.",
    )
    parser.add_argument(
        "--events-file",
        type=Path,
        default=None,
        help="SYM-format events.jsonl file (for event_id->date resolution). "
             "Defaults to <raw inputs>/data/events/events.jsonl.",
    )
    parser.add_argument(
        "--corpus-dir",
        type=Path,
        default=None,
        help="Organized corpus directory (date folders). Defaults to corpus_root().",
    )
    args = parser.parse_args()

    raw_root = corpus_root().parent / "raw"
    threads_path = (
        args.threads_file or (raw_root / "data" / "threads" / "threads.jsonl")
    ).resolve()
    events_path = (
        args.events_file or (raw_root / "data" / "events" / "events.jsonl")
    ).resolve()
    organized = (args.corpus_dir or corpus_root()).resolve()

    # Build event_id -> date lookup from events.jsonl for verification
    event_dates = {}
    with open(events_path, "r", encoding="utf-8") as f:
        for line in f:
            e = json.loads(line.strip())
            event_dates[e["event_id"]] = e["start_date"]

    # Load all threads
    threads = []
    with open(threads_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            threads.append(json.loads(line))

    print(f"Loaded {len(threads)} threads")

    # For each thread, determine which dates it spans
    # and build a per-date mapping
    threads_by_date = defaultdict(list)
    for thread in threads:
        thread_dates = set()
        for eid in thread["events"]:
            # Try lookup, fallback to parsing event_id
            date = event_dates.get(eid, event_id_to_date(eid))
            thread_dates.add(date)

        # Create a thread summary for each participating date
        thread_summary = {
            "thread_id": thread["thread_id"],
            "topic": thread["topic"],
            "status": thread["status"],
            "confidence": thread.get("confidence"),
            "resolution_event": thread.get("resolution_event"),
            "all_events": thread["events"],
            "spans_dates": sorted(thread_dates),
        }
        if "annotator_note" in thread:
            thread_summary["annotator_note"] = thread["annotator_note"]

        for date in thread_dates:
            # Filter to only events on this date
            date_events = [eid for eid in thread["events"]
                          if event_dates.get(eid, event_id_to_date(eid)) == date]
            entry = dict(thread_summary)
            entry["events_on_this_date"] = date_events
            threads_by_date[date].append(entry)

    print(f"Threads span {len(threads_by_date)} unique dates")

    # Write to date folders
    written = 0
    skipped = 0
    for date in sorted(threads_by_date.keys()):
        folder = organized / date
        events_file = folder / "events.json"

        if not folder.exists():
            print(f"  WARNING: No folder for {date}")
            skipped += 1
            continue

        if events_file.exists():
            with open(events_file, "r", encoding="utf-8") as f:
                data = json.load(f)
        else:
            data = {}

        data["sym_threads"] = threads_by_date[date]

        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        written += 1

    print(f"Wrote sym_threads to {written} date folders")
    if skipped:
        print(f"Skipped {skipped} dates (no folder)")

    # Show a multi-date thread example
    for thread in threads:
        dates = set()
        for eid in thread["events"]:
            dates.add(event_dates.get(eid, event_id_to_date(eid)))
        if len(dates) > 2:
            print(f"\nMulti-date thread example: {thread['thread_id']} - {thread['topic']}")
            print(f"  Spans: {sorted(dates)}")
            print(f"  Events: {len(thread['events'])}")
            break


if __name__ == "__main__":
    main()
