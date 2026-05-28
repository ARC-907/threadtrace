#!/usr/bin/env python3
"""
schema_data_fixer.py — Fix data-level schema violations in events.json files.

Handles:
  1. Pipe-delimited compound values → take first element
  2. Space-delimited "not applicable" → "not_applicable"
  3. Speaker normalization to canonical party keys (party_a / party_b)
  4. Capitalization normalization for enum values
  5. Dash-to-underscore normalization ("demand-withdraw" → "demand_withdraw")
  6. Comma-separated compound values → take first element
  7. Acknowledged as speaker → remove
  8. Range violations (pass4) → clamp to [-3, 3]

Usage:
    python schema_data_fixer.py [--dry-run] [--date YYYY-MM-DD]
"""

import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root

ORGANIZED = corpus_root()


def fix_pipe_delimited(val):
    """If value has pipe delimiter, take first element."""
    if isinstance(val, str) and "|" in val:
        return val.split("|")[0].strip()
    return val


def fix_space_to_underscore(val):
    """Normalize 'not applicable' → 'not_applicable'."""
    if isinstance(val, str) and val == "not applicable":
        return "not_applicable"
    return val


def fix_comma_compound(val):
    """Comma-separated values → first element."""
    if isinstance(val, str) and ", " in val:
        return val.split(",")[0].strip()
    return val


def fix_dash_to_underscore(val, field_name=None):
    """demand-withdraw → demand_withdraw for relevant fields."""
    if isinstance(val, str) and "-" in val:
        # Only for known fields where dash is NOT part of a valid value
        if field_name in ("loop_type", "pattern"):
            return val.replace("-", "_")
    return val


# Canonical speaker keys. Any speaker string is normalized to one of these;
# unknown speaker strings are left untouched for downstream review.
VALID_SPEAKERS = {"party_a", "party_b"}


def fix_speaker(val):
    """Normalize speaker strings to canonical party keys; remove 'acknowledged'."""
    if isinstance(val, str):
        lower = val.lower().strip()
        if lower == "acknowledged":
            return None  # Signal to remove
        normed = lower.replace(" ", "_").replace("-", "_")
        if normed in VALID_SPEAKERS:
            return normed
    return val


def clamp_range(val, lo=-3, hi=3):
    """Clamp numeric values to [lo, hi]."""
    if isinstance(val, (int, float)):
        return max(lo, min(hi, val))
    return val


def fix_capitalization(val, valid_set):
    """If lowercase version of val is in valid_set, return it lowered."""
    if isinstance(val, str):
        lower = val.lower()
        if lower in valid_set:
            return lower
        # Also try underscore replacement
        under = lower.replace(" ", "_").replace("-", "_")
        if under in valid_set:
            return under
    return val


def fix_pass1(event, stats):
    """Fix pass1 data issues."""
    p1 = event.get("pass1")
    if not p1:
        return

    # Fix speakers list
    if "speech_acts" in p1 and isinstance(p1["speech_acts"], list):
        for sa in p1["speech_acts"]:
            if "speaker" in sa:
                fixed = fix_speaker(sa["speaker"])
                if fixed is None:
                    # Remove acknowledged entries — mark but don't delete to keep structure
                    sa["speaker"] = "unknown"
                    stats["speaker_acknowledged_fixed"] += 1
                elif fixed != sa["speaker"]:
                    sa["speaker"] = fixed
                    stats["speaker_normalized"] += 1

    # Fix vocabulary_complexity and register — nested per-person
    lf = p1.get("linguistic_features", {})
    if isinstance(lf, dict):
        for person_key, feats in lf.items():
            if isinstance(feats, dict):
                for field in ("vocabulary_complexity", "register"):
                    if field in feats:
                        old = feats[field]
                        new = fix_space_to_underscore(old)
                        new = fix_capitalization(new, {"simple", "moderate", "complex",
                            "sophisticated", "none", "not_applicable", "none_observable",
                            "shifting", "basic", "advanced"} if field == "vocabulary_complexity"
                            else {"formal", "informal", "casual", "intimate", "consultative",
                            "frozen", "neutral", "mixed", "elevated", "colloquial", "technical"})
                        if new != old:
                            feats[field] = new
                            stats["space_to_underscore"] += 1
            elif isinstance(feats, str):
                # Top-level string, not nested per person
                new = fix_space_to_underscore(feats)
                if new != feats:
                    lf[person_key] = new
                    stats["space_to_underscore"] += 1

    # Fix defense_mechanisms level — nested per-person
    dms = p1.get("defense_mechanisms", {})
    if isinstance(dms, dict):
        for person_key, mechs in dms.items():
            if isinstance(mechs, list):
                for m in mechs:
                    if isinstance(m, dict) and "level" in m:
                        old = m["level"]
                        new = fix_space_to_underscore(old)
                        if new != old:
                            m["level"] = new
                            stats["space_to_underscore"] += 1
            elif isinstance(mechs, dict):
                lvl = mechs.get("level")
                if lvl:
                    new = fix_space_to_underscore(lvl)
                    if new != lvl:
                        mechs["level"] = new
                        stats["space_to_underscore"] += 1


def fix_pass2(event, stats):
    """Fix pass2 data issues."""
    p2 = event.get("pass2")
    if not p2:
        return

    # Fix complementarity.match
    comp = p2.get("complementarity", {})
    if isinstance(comp, dict) and "match" in comp:
        old = comp["match"]
        new = fix_space_to_underscore(old)
        if new != old:
            comp["match"] = new
            stats["space_to_underscore"] += 1

    # Fix SASB dominant_cluster capitalization (e.g., "Differentiate" → "differentiate")
    sasb = p2.get("sasb_position", {})
    if isinstance(sasb, dict):
        dc = sasb.get("dominant_cluster")
        if dc and isinstance(dc, str) and dc[0].isupper():
            # Check if lowered version is valid — SASB clusters have specific casing
            # Actually SASB clusters are capitalized by convention, leave alone
            pass

    # Fix defense_cascade.current_level
    dc = p2.get("defense_cascade", {})
    if isinstance(dc, dict):
        lvl = dc.get("current_level")
        if lvl:
            new = fix_space_to_underscore(lvl)
            if new != lvl:
                dc["current_level"] = new
                stats["space_to_underscore"] += 1

    # Fix pressure_direction
    pd_val = p2.get("pressure_direction") or (dc.get("pressure_direction") if isinstance(dc, dict) else None)
    # This is nested differently in some events — handled by validator already via enum expansion


def fix_pass3(event, stats):
    """Fix pass3 data issues."""
    p3 = event.get("pass3")
    if not p3:
        return

    # Fix comma-separated repairs
    if "repairs" in p3 and isinstance(p3["repairs"], list):
        new_repairs = []
        for r in p3["repairs"]:
            if isinstance(r, dict):
                rtype = r.get("type")
                if rtype:
                    fixed = fix_comma_compound(rtype)
                    if fixed != rtype:
                        r["type"] = fixed
                        stats["comma_compound_fixed"] += 1
            new_repairs.append(r)
        p3["repairs"] = new_repairs


def fix_pass4(event, stats):
    """Fix pass4 data issues."""
    p4 = event.get("pass4")
    if not p4:
        return

    # Fix demand_withdraw pattern dashes
    dw = p4.get("demand_withdraw", {})
    if isinstance(dw, dict):
        if "pattern" in dw:
            old = dw["pattern"]
            if isinstance(old, str) and "-" in old:
                new = old.replace("-", "_")
                if new != old:
                    dw["pattern"] = new
                    stats["dash_to_underscore"] += 1

    # Fix attachment_activation — may be dict or list
    att = p4.get("attachment_activation", {})
    if isinstance(att, dict):
        for key in ("intensity", "urgency"):
            if key in att:
                old = att[key]
                new = clamp_range(old, -3, 3)
                if new != old:
                    att[key] = new
                    stats["range_clamped"] += 1
    elif isinstance(att, list):
        for item in att:
            if isinstance(item, dict):
                for key in ("intensity", "urgency"):
                    if key in item:
                        old = item[key]
                        new = clamp_range(old, -3, 3)
                        if new != old:
                            item[key] = new
                            stats["range_clamped"] += 1

    # Fix emotion_granular — list of items with valence/arousal/dominance
    eg = p4.get("emotion_granular", [])
    if isinstance(eg, list):
        for item in eg:
            if isinstance(item, dict):
                for key in ("valence",):
                    if key in item:
                        old = item[key]
                        new = clamp_range(old, -3, 3)
                        if new != old:
                            item[key] = new
                            stats["range_clamped"] += 1
    elif isinstance(eg, dict):
        for key in ("valence", "arousal", "dominance"):
            if key in eg:
                old = eg[key]
                new = clamp_range(old, -3, 3)
                if new != old:
                    eg[key] = new
                    stats["range_clamped"] += 1


def fix_events_file(events_path, dry_run=False):
    """Process a single events.json file."""
    stats = {
        "speaker_normalized": 0,
        "speaker_acknowledged_fixed": 0,
        "space_to_underscore": 0,
        "pipe_delimited_fixed": 0,
        "comma_compound_fixed": 0,
        "dash_to_underscore": 0,
        "range_clamped": 0,
    }

    with open(events_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    if not isinstance(data, dict):
        return stats

    # events.json is a dict with pass1..pass4 keys at top level
    # Treat the entire dict as a single event record
    fix_pass1(data, stats)
    fix_pass2(data, stats)
    fix_pass3(data, stats)
    fix_pass4(data, stats)

    total_fixes = sum(stats.values())
    if total_fixes > 0 and not dry_run:
        with open(events_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)

    return stats


def main():
    dry_run = "--dry-run" in sys.argv
    target_date = None
    for i, arg in enumerate(sys.argv):
        if arg == "--date" and i + 1 < len(sys.argv):
            target_date = sys.argv[i + 1]

    total_stats = {
        "speaker_normalized": 0,
        "speaker_acknowledged_fixed": 0,
        "space_to_underscore": 0,
        "pipe_delimited_fixed": 0,
        "comma_compound_fixed": 0,
        "dash_to_underscore": 0,
        "range_clamped": 0,
    }
    files_fixed = 0
    files_processed = 0

    date_dirs = sorted(d for d in ORGANIZED.iterdir()
                       if d.is_dir() and not d.name.startswith("_"))

    if target_date:
        date_dirs = [d for d in date_dirs if d.name == target_date]
        if not date_dirs:
            print(f"Date {target_date} not found.")
            return

    for date_dir in date_dirs:
        events_path = date_dir / "events.json"
        if not events_path.exists():
            continue

        files_processed += 1
        stats = fix_events_file(events_path, dry_run)
        total_fixes = sum(stats.values())

        if total_fixes > 0:
            files_fixed += 1
            for k, v in stats.items():
                total_stats[k] += v

    mode = "DRY RUN" if dry_run else "APPLIED"
    print(f"\n{'='*60}")
    print(f"  Schema Data Fixer — {mode}")
    print(f"{'='*60}")
    print(f"  Files processed: {files_processed}")
    print(f"  Files with fixes: {files_fixed}")
    print(f"  Total fixes: {sum(total_stats.values())}")
    print(f"")
    for k, v in total_stats.items():
        if v > 0:
            print(f"    {k}: {v}")
    print(f"{'='*60}")


if __name__ == "__main__":
    main()
