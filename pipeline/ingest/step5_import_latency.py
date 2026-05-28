# -*- coding: utf-8 -*-
"""Ingest stage — Step 5: Import latency baselines and clinical crosswalk.

Imports response-latency baseline files plus a clinical crosswalk and timeline
metrics from the SYM-format analysis directory, and writes a combined
reference file (latency_baselines.json) into the organized corpus.

Input files are discovered by glob pattern so date-stamped exports are picked
up automatically:
    latency_stress_test*.json   — latency baselines (two most recent used)
    clinical_crosswalk*.yml     — clinical crosswalk
    timeline_metrics*.json      — timeline metrics

Usage:
    python step5_import_latency.py [--analysis-dir DIR] [--corpus-dir DIR]

Defaults:
    --analysis-dir  = <raw inputs>/analysis
    --corpus-dir    = corpus_root() from config
"""
import argparse
import json
import sys
from datetime import date
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root


def _latest(directory: Path, pattern: str) -> Path:
    """Return the most recent file matching pattern (sorted by name desc)."""
    matches = sorted(directory.glob(pattern), reverse=True)
    if not matches:
        raise FileNotFoundError(f"No file matching {pattern!r} in {directory}")
    return matches[0]


def main():
    parser = argparse.ArgumentParser(
        description="Import latency baselines and clinical crosswalk into the corpus."
    )
    parser.add_argument(
        "--analysis-dir",
        type=Path,
        default=None,
        help="SYM-format analysis directory. Defaults to <raw inputs>/analysis.",
    )
    parser.add_argument(
        "--corpus-dir",
        type=Path,
        default=None,
        help="Organized corpus directory (date folders). Defaults to corpus_root().",
    )
    args = parser.parse_args()

    analysis_dir = (
        args.analysis_dir or (corpus_root().parent / "raw" / "analysis")
    ).resolve()
    organized = (args.corpus_dir or corpus_root()).resolve()

    # 1+2. Discover latency stress tests — newest is "latest", next is "earlier".
    latency_files = sorted(analysis_dir.glob("latency_stress_test*.json"), reverse=True)
    if not latency_files:
        raise FileNotFoundError(
            f"No latency_stress_test*.json found in {analysis_dir}"
        )
    latest_path = latency_files[0]
    earlier_path = latency_files[1] if len(latency_files) > 1 else None

    with open(latest_path, "r", encoding="utf-8") as f:
        latency_main = json.load(f)

    latency_early = {}
    if earlier_path is not None:
        with open(earlier_path, "r", encoding="utf-8") as f:
            latency_early = json.load(f)

    # 3. Import clinical crosswalk
    crosswalk_path = _latest(analysis_dir, "clinical_crosswalk*.yml")
    with open(crosswalk_path, "r", encoding="utf-8") as f:
        crosswalk = yaml.safe_load(f)

    # 4. Import timeline metrics
    timeline_path = _latest(analysis_dir, "timeline_metrics*.json")
    with open(timeline_path, "r", encoding="utf-8") as f:
        timeline_metrics = json.load(f)

    # Build combined reference file
    baselines = {
        "source": "ingest/step5_import_latency",
        "imported_at": date.today().isoformat(),
        "latency_baselines": {
            "latest": {
                "file": latest_path.name,
                "metadata": latency_main["metadata"],
                "simulation": latency_main["simulation"],
                "monthly_load": latency_main["monthly_load"],
            },
            "earlier": {
                "file": earlier_path.name if earlier_path is not None else None,
                "metadata": latency_early.get("metadata", {}),
                "simulation": latency_early.get("simulation", {}),
                "monthly_load": latency_early.get("monthly_load", {}),
            }
        },
        "latency_bands": {
            "immediate": {"max_minutes": 5, "label": "Immediate (<5 min)"},
            "quick": {"max_minutes": 30, "label": "Quick (5-30 min)"},
            "standard": {"max_minutes": 120, "label": "Standard (30 min - 2 hr)"},
            "delayed": {"max_minutes": 480, "label": "Delayed (2-8 hr)"},
            "extended": {"max_minutes": 1440, "label": "Extended (8-24 hr)"},
            "prolonged": {"max_minutes": None, "label": "Prolonged (>24 hr)"}
        },
        "clinical_crosswalk": crosswalk,
        "timeline_metrics": timeline_metrics,
    }

    output_path = organized / "latency_baselines.json"
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(baselines, f, indent=2, ensure_ascii=False)

    print(f"Wrote {output_path}")
    print(f"  Latency baseline (latest): mean={latency_main['simulation']['latency']['baseline_mean_hours']:.2f}h, p50={latency_main['simulation']['latency']['baseline_p50_hours']:.2f}h")
    print(f"  Monthly load periods: {len(latency_main['monthly_load'])}")
    print(f"  Clinical crosswalk claims: {len(crosswalk.get('claims', []))}")
    print(f"  Latency bands defined: {len(baselines['latency_bands'])}")


if __name__ == "__main__":
    main()
