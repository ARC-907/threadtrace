# -*- coding: utf-8 -*-
"""Ingest stage — Step 1: Ingest structured events into date folders.

Reads the SYM-format events export (one JSON event per line) and groups each
event by its start_date. Each event's date maps to {corpus}/{date}/events.json
under the 'sym_events' key.

Usage:
    python step1_ingest_sym_events.py [--events-file PATH] [--corpus-dir DIR]

Defaults:
    --events-file  = <raw inputs>/data/events/events.jsonl
    --corpus-dir   = corpus_root() from config
"""
import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root


def main():
    parser = argparse.ArgumentParser(
        description="Ingest structured (SYM-format) events into date folders."
    )
    parser.add_argument(
        "--events-file",
        type=Path,
        default=None,
        help="SYM-format events.jsonl file. "
             "Defaults to <raw inputs>/data/events/events.jsonl.",
    )
    parser.add_argument(
        "--corpus-dir",
        type=Path,
        default=None,
        help="Organized corpus directory (date folders). Defaults to corpus_root().",
    )
    args = parser.parse_args()

    sym_path = (
        args.events_file
        or (corpus_root().parent / "raw" / "data" / "events" / "events.jsonl")
    ).resolve()
    organized = (args.corpus_dir or corpus_root()).resolve()

    # Load all events, group by date
    events_by_date = defaultdict(list)
    total = 0
    with open(sym_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            event = json.loads(line)
            date = event["start_date"]
            events_by_date[date].append(event)
            total += 1

    print(f"Loaded {total} events across {len(events_by_date)} unique dates")

    written = 0
    skipped_no_folder = 0
    skipped_dates = []

    for date in sorted(events_by_date.keys()):
        folder = organized / date
        events_file = folder / "events.json"

        if not folder.exists():
            skipped_no_folder += 1
            skipped_dates.append(date)
            continue

        # Load existing events.json
        if events_file.exists():
            with open(events_file, "r", encoding="utf-8") as f:
                data = json.load(f)
        else:
            data = {}

        # Write sym_events (replace if already exists to allow re-runs)
        data["sym_events"] = events_by_date[date]

        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)

        written += 1

    print(f"Wrote sym_events to {written} date folders")
    print(f"Events placed: {total - sum(len(events_by_date[d]) for d in skipped_dates)}")
    if skipped_dates:
        print(f"Skipped {skipped_no_folder} dates (no folder): {skipped_dates}")

    # Verify a sample — the first ingested date with events
    if events_by_date:
        sample_date = sorted(events_by_date.keys())[0]
        sample_file = organized / sample_date / "events.json"
        if sample_file.exists():
            with open(sample_file, "r", encoding="utf-8") as f:
                d = json.load(f)
            sym = d.get("sym_events", [])
            print(f"\nVerification - {sample_date}: {len(sym)} sym_events")
            if sym:
                print(f"  First: {sym[0]['event_id']} - {sym[0]['content_summary'][:80]}")


if __name__ == "__main__":
    main()
