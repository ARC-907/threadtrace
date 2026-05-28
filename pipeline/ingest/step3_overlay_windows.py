# -*- coding: utf-8 -*-
"""Ingest stage — Step 3: Overlay temporal windows onto applicable date folders.

Reads the SYM-format windows export and adds a 'temporal_windows' key to
events.json for each date that falls within a window's valid range. Windows
describe time-bounded context (e.g. work-shift intervals or physiological
anchor phases) that applies across a span of dates.

Usage:
    python step3_overlay_windows.py [--windows-file PATH] [--corpus-dir DIR]

Defaults:
    --windows-file  = <raw inputs>/data/windows.json
    --corpus-dir    = corpus_root() from config
"""
import argparse
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root


def date_range(start_str, end_str):
    """Generate all dates between start and end inclusive."""
    start = datetime.strptime(start_str, "%Y-%m-%d")
    end = datetime.strptime(end_str, "%Y-%m-%d")
    current = start
    while current <= end:
        yield current.strftime("%Y-%m-%d")
        current += timedelta(days=1)


def main():
    parser = argparse.ArgumentParser(
        description="Overlay temporal windows (SYM-format) onto date folders."
    )
    parser.add_argument(
        "--windows-file",
        type=Path,
        default=None,
        help="SYM-format windows.json file. "
             "Defaults to <raw inputs>/data/windows.json.",
    )
    parser.add_argument(
        "--corpus-dir",
        type=Path,
        default=None,
        help="Organized corpus directory (date folders). Defaults to corpus_root().",
    )
    args = parser.parse_args()

    windows_path = (
        args.windows_file or (corpus_root().parent / "raw" / "data" / "windows.json")
    ).resolve()
    organized = (args.corpus_dir or corpus_root()).resolve()

    with open(windows_path, "r", encoding="utf-8") as f:
        windows_data = json.load(f)

    windows = windows_data["windows"]
    print(f"Loaded {len(windows)} temporal windows")

    # Build per-date window annotations
    date_windows = {}
    for w in windows:
        valid_from = w["valid_from"]
        valid_to = w["valid_to"]

        # Build the annotation for this window
        annotation = {
            "window_id": w["window_id"],
            "type": w["type"],
            "label": w["label"],
            "actors": w["actors"],
        }

        if w["type"] == "WORK_SHIFT":
            annotation["shift_start"] = w["start_time"]
            annotation["shift_end"] = w["end_time"]
            annotation["uncertainty_hours"] = w.get("uncertainty_hours")

        elif w["type"] == "PHYSIOLOGICAL_ANCHOR":
            annotation["cycle_day_1"] = w.get("cycle_day_1")
            annotation["uncertainty_days"] = w.get("uncertainty_days")
            # Pre-compute phase for each date
            phase_windows = w.get("phase_windows", {})
            # Convert phase windows to date->phase lookup
            phase_by_date = {}
            for phase_name, (phase_start, phase_end) in phase_windows.items():
                for d in date_range(phase_start, phase_end):
                    phase_by_date[d] = phase_name

            annotation["_phase_lookup"] = phase_by_date

        # Apply to every date in the valid range
        for d in date_range(valid_from, valid_to):
            if d not in date_windows:
                date_windows[d] = []

            entry = dict(annotation)
            # For physiological windows, add the phase for this specific date
            if "_phase_lookup" in entry:
                phase_lookup = entry.pop("_phase_lookup")
                entry["phase_on_date"] = phase_lookup.get(d, "inter-phase")

            date_windows[d].append(entry)

    print(f"Windows cover {len(date_windows)} unique dates")

    # Write to date folders
    written = 0
    no_folder = 0
    for date in sorted(date_windows.keys()):
        folder = organized / date
        events_file = folder / "events.json"

        if not folder.exists():
            no_folder += 1
            continue

        if events_file.exists():
            with open(events_file, "r", encoding="utf-8") as f:
                data = json.load(f)
        else:
            data = {}

        data["temporal_windows"] = date_windows[date]

        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        written += 1

    print(f"Wrote temporal_windows to {written} date folders")
    if no_folder:
        print(f"  {no_folder} dates had no folder (outside message date range)")

    # Show a sample — the first date covered by a window
    if date_windows:
        sample = sorted(date_windows.keys())[0]
        sf = organized / sample / "events.json"
        if sf.exists():
            with open(sf, "r", encoding="utf-8") as f:
                d = json.load(f)
            tw = d.get("temporal_windows", [])
            print(f"\nSample {sample}: {len(tw)} windows")
            for w in tw:
                phase = w.get("phase_on_date", "")
                print(f"  {w['type']}: {w['label']}" + (f" | phase: {phase}" if phase else ""))


if __name__ == "__main__":
    main()
