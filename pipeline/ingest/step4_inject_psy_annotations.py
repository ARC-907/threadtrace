# -*- coding: utf-8 -*-
"""Ingest stage — Step 4: Inject psychological annotations into date folders.

Reads the SYM-format psychological annotations export (one JSON annotation per
line), maps each annotation's event_id to a date, and adds the scored
constructs under the 'psy_annotations' key in events.json.

Usage:
    python step4_inject_psy_annotations.py [--annotations-file PATH]
                                           [--corpus-dir DIR]

Defaults:
    --annotations-file  = <raw inputs>/analysis/psy_annotations.jsonl
    --corpus-dir        = corpus_root() from config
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
        description="Inject psychological annotations (SYM-format) into date folders."
    )
    parser.add_argument(
        "--annotations-file",
        type=Path,
        default=None,
        help="SYM-format psychological annotations .jsonl file. "
             "Defaults to <raw inputs>/analysis/psy_annotations.jsonl.",
    )
    parser.add_argument(
        "--corpus-dir",
        type=Path,
        default=None,
        help="Organized corpus directory (date folders). Defaults to corpus_root().",
    )
    args = parser.parse_args()

    annotations_path = (
        args.annotations_file
        or (corpus_root().parent / "raw" / "analysis" / "psy_annotations.jsonl")
    ).resolve()
    organized = (args.corpus_dir or corpus_root()).resolve()

    # Load annotations, group by date
    annotations_by_date = defaultdict(list)
    total = 0
    constructs_seen = set()

    with open(annotations_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            annot = json.loads(line)
            date = event_id_to_date(annot["event_id"])
            annotations_by_date[date].append(annot)
            total += 1
            for c in annot.get("constructs", []):
                constructs_seen.add(c["name"])

    print(f"Loaded {total} annotations across {len(annotations_by_date)} dates")
    print(f"Constructs scored: {sorted(constructs_seen)}")

    # Write to date folders
    written = 0
    for date in sorted(annotations_by_date.keys()):
        folder = organized / date
        events_file = folder / "events.json"

        if not folder.exists():
            print(f"  WARNING: No folder for {date}")
            continue

        if events_file.exists():
            with open(events_file, "r", encoding="utf-8") as f:
                data = json.load(f)
        else:
            data = {}

        data["psy_annotations"] = annotations_by_date[date]

        with open(events_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        written += 1

    print(f"Wrote psy_annotations to {written} date folders")

    # Show a sample — the first date with annotations
    if annotations_by_date:
        sample = sorted(annotations_by_date.keys())[0]
        sf = organized / sample / "events.json"
        if sf.exists():
            with open(sf, "r", encoding="utf-8") as f:
                d = json.load(f)
            pa = d.get("psy_annotations", [])
            print(f"\nSample {sample}: {len(pa)} annotations")
            for a in pa[:2]:
                for c in a.get("constructs", []):
                    print(f"  {a['event_id']}: {c['name']}={c['score']} (confidence={c['confidence']})")


if __name__ == "__main__":
    main()
