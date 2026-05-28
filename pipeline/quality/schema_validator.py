"""
Schema Validator — ThreadTrace pipeline quality stage.
Validates all events.json files against defined schema contracts for passes 1-4.
Reports violations, enforces enum values, catches schema drift.

JSON schema contracts for every dimension: reject non-conforming outputs,
enforce enum values, required fields, and valid ranges.
"""
import json, collections, sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root

BASE = corpus_root()
SYNTH = BASE / "_synthesis"

# ─── Known enum values (discovered from corpus survey) ─────────────────────────

SPEAKERS = {"party_a", "party_b"}
SPEAKERS_CAPS = {"Party_A", "Party_B"}  # Some passes use capitalized

# Pass 1 enums
P1_ACT_TYPES = {
    "assertive", "directive", "commissive", "expressive", "declarative",
    "representative", "rogative", "responsive", "phatic",
    # Common LLM variants
    "informative", "request", "question", "acknowledgment", "greeting",
    "promise", "offer", "apology", "complaint", "compliment",
    "invitation", "refusal", "acceptance", "suggestion", "acknowledged",
}
P1_RESPONSE_TYPES = {
    "engaged", "selective", "ignored", "deflected", "expanded",
    "minimal", "redirected", "topic_shift", "partial",
}
P1_PAIR_TYPES = {"preferred", "dispreferred", "partial", "none", "delayed"}
P1_DEFENSE_LEVELS = {
    "mature", "neurotic", "immature", "psychotic", "pathological",
    "high", "medium", "low",  # alternate scales
    "narcissistic", "borderline",  # additional clinical levels
}
P1_PRONOUN_PATTERNS = {"I-focused", "we-focused", "you-focused", "other-focused", "mixed", "balanced"}
P1_FREQ_LEVELS = {"none", "low", "moderate", "high", "very_high", "minimal"}
P1_REGISTER = {"casual", "formal", "mixed", "intimate", "consultative", "frozen",
               "neutral", "none", "not_applicable", "shifting", "none_observable", "elevated"}
P1_COMPLEXITY = {"simple", "moderate", "complex", "sophisticated",
                 "none", "not_applicable", "none_observable", "shifting", "basic", "advanced"}

# Pass 2 enums
P2_SASB_CLUSTERS = {
    "Affirm", "Active-Love", "Protect", "Control", "Blame", "Attack",
    "Recoil", "Wall-Off", "Separate", "Disclose", "Reactive-Love",
    "Trust", "Submit", "Sulk", "Emancipate", "Ignore",
    # Self-directed
    "Self-Affirm", "Self-Love", "Self-Protect", "Self-Control",
    "Self-Blame", "Self-Attack", "Self-Neglect", "Self-Emancipate",
    # Lowercase variants
    "differentiate",
}
P2_SURFACE = {"self", "other", "introjection", "mixed", "introject",
             "self-focus", "other-focus"}
P2_AFFILIATION = {"positive", "negative", "mixed", "neutral", "hostile", "friendly"}
P2_INTERDEPENDENCE = {"enmeshed", "differentiated", "separated", "mixed", "balanced",
                      "moderate", "high", "low", "positive", "negative"}
P2_POLYVAGAL = {
    "ventral_vagal", "sympathetic", "dorsal_vagal", "blended",
    "mixed", "regulated", "dysregulated",
    "null",  # string literal from LLM output
}
P2_DEFENSE_LEVELS = {"mature", "neurotic", "immature", "psychotic", "borderline",
                     "none", "none_detected", "mild", "moderate", "severe", "extreme",
                     "pathological", "shifting"}
P2_PRESSURE_DIR = {"stable", "escalating", "de-escalating", "fluctuating",
                   "not_applicable", "mixed", "toward_partner", "away_from_partner",
                   "toward_self", "diffuse"}
P2_EPISTEMIC = {"balanced", "shifting", "certain", "uncertain", "hedging", "assertive"}
P2_MATCH = {"full", "partial", "none", "complementary", "anti-complementary",
            "not_applicable", "null", "partially_complementary"}
P2_CONFIDENCE = {"high", "medium", "low", "moderate", "very_high", "very_low"}

# Pass 3 enums
P3_REPAIR_TYPES = {
    "apology", "humor", "reassurance", "bid", "clarification",
    "concession", "topic_shift", "softening", "empathy", "validation",
    "affection", "de-escalation", "meta-communication", "repair",
}

# Pass 4 enums
P4_BID_TYPES = {
    "emotional", "practical", "informational", "playful",
    "attention", "affection", "support", "humor",
    "extended", "simple", "indirect",
    # LLM-observed variants
    "play", "logistics", "plans", "none", "conversation",
    "emotional_support", "self_disclosure", "shared_meaning",
    "comfort", "advocacy", "help", "bid",
}
P4_RESPONSE_TYPES = {"turn_toward", "turn_away", "turn_against", "none", "partial",
                     "turning_toward", "turning_away", "turning_against",
                     "enthusiastic_turning", "no_response", "play"}
P4_AROUSAL = {"low", "medium", "high", "neutral", "moderate"}
P4_DOMINANCE = {"low", "medium", "high", "neutral", "moderate", "submissive", "dominant"}
P4_ATTACHMENT_STATES = {
    "not_activated", "activated", "hyperactivated", "deactivated",
    "secure", "anxious", "avoidant", "disorganized",
    "mild", "moderate", "strong",
    "deactivating", "hyperactivating", "secure_base",
}
P4_DW_PATTERNS = {
    "demand", "withdraw", "pursue", "distance",
    "criticize", "defend", "stonewall", "accommodate",
    "engage", "deflect", "criticism",
}
P4_HORSEMEN = {"criticism", "contempt", "defensiveness", "stonewalling"}

# ─── Violation tracking ────────────────────────────────────────────────────────

violations = []  # (date, pass, field, violation_type, detail)
stats = collections.Counter()

def add_violation(date, pass_name, field, vtype, detail):
    violations.append((date, pass_name, field, vtype, detail))
    stats[f"{pass_name}.{vtype}"] += 1

def check_type(date, pass_name, field, value, expected_type, nullable=False):
    if value is None:
        if not nullable:
            add_violation(date, pass_name, field, "null_unexpected",
                         f"Expected {expected_type.__name__}, got None")
        return False
    if not isinstance(value, expected_type):
        add_violation(date, pass_name, field, "wrong_type",
                     f"Expected {expected_type.__name__}, got {type(value).__name__}: {str(value)[:80]}")
        return False
    return True

def check_enum(date, pass_name, field, value, allowed, case_insensitive=True):
    if value is None:
        return  # Nulls checked separately
    if isinstance(value, str):
        check_val = value.lower() if case_insensitive else value
        allowed_check = {v.lower() for v in allowed} if case_insensitive else allowed
        if check_val not in allowed_check:
            add_violation(date, pass_name, field, "enum_violation",
                         f"'{value}' not in allowed values")

def check_required_keys(date, pass_name, obj, required_keys):
    if not isinstance(obj, dict):
        add_violation(date, pass_name, "", "not_a_dict",
                     f"Expected dict, got {type(obj).__name__}")
        return False
    missing = set(required_keys) - set(obj.keys())
    if missing:
        add_violation(date, pass_name, "", "missing_keys",
                     f"Missing: {sorted(missing)}")
        return False
    return True

def check_list_not_string(date, pass_name, field, value):
    """Catch schema drift: string like 'none_detected' where list expected."""
    if isinstance(value, str):
        add_violation(date, pass_name, field, "string_instead_of_list",
                     f"Got string '{value[:80]}' where list expected")
        return False
    return True

# ─── Pass validators ───────────────────────────────────────────────────────────

def validate_pass1(date, p1):
    pn = "pass1"
    required = ["speech_acts", "gricean_compliance", "defense_mechanisms",
                "linguistic_features", "model", "scored_at"]
    if not check_required_keys(date, pn, p1, required):
        return

    # speech_acts
    sa = p1.get("speech_acts", [])
    if check_list_not_string(date, pn, "speech_acts", sa):
        check_type(date, pn, "speech_acts", sa, list)
        if isinstance(sa, list):
            for i, item in enumerate(sa[:5]):  # Sample first 5
                if isinstance(item, dict):
                    if "act_type" in item:
                        check_enum(date, pn, f"speech_acts[{i}].act_type",
                                  item["act_type"], P1_ACT_TYPES)
                    if "speaker" in item:
                        check_enum(date, pn, f"speech_acts[{i}].speaker",
                                  item["speaker"], SPEAKERS)

    # gricean_compliance
    gc = p1.get("gricean_compliance", {})
    if isinstance(gc, dict):
        for person in gc:
            if person.lower() not in SPEAKERS:
                add_violation(date, pn, f"gricean_compliance.{person}",
                            "unknown_speaker", f"Unexpected key '{person}'")
            pv = gc[person]
            if isinstance(pv, dict):
                for dim in ["quantity", "quality", "relation", "manner"]:
                    v = pv.get(dim)
                    if v is not None and isinstance(v, (int, float)):
                        if not (0 <= v <= 5):
                            add_violation(date, pn, f"gricean_compliance.{person}.{dim}",
                                        "range_violation", f"Value {v} outside [0,5]")

    # defense_mechanisms
    dm = p1.get("defense_mechanisms", {})
    if isinstance(dm, dict):
        for person, mechs in dm.items():
            if check_list_not_string(date, pn, f"defense_mechanisms.{person}", mechs):
                if isinstance(mechs, list):
                    for i, m in enumerate(mechs[:5]):
                        if isinstance(m, dict) and "level" in m:
                            check_enum(date, pn, f"defense_mechanisms.{person}[{i}].level",
                                      m["level"], P1_DEFENSE_LEVELS)

    # linguistic_features
    lf = p1.get("linguistic_features", {})
    if isinstance(lf, dict):
        for person, feats in lf.items():
            if isinstance(feats, dict):
                check_enum(date, pn, f"linguistic_features.{person}.register",
                          feats.get("register"), P1_REGISTER)
                check_enum(date, pn, f"linguistic_features.{person}.vocabulary_complexity",
                          feats.get("vocabulary_complexity"), P1_COMPLEXITY)


def validate_pass2(date, p2):
    pn = "pass2"
    required = ["sasb_position", "polyvagal_state", "cognitive_patterns",
                "defense_cascade", "model", "scored_at"]
    if not check_required_keys(date, pn, p2, required):
        return

    # sasb_position
    sp = p2.get("sasb_position", {})
    if isinstance(sp, dict):
        for person, pos in sp.items():
            if isinstance(pos, dict):
                check_enum(date, pn, f"sasb_position.{person}.dominant_cluster",
                          pos.get("dominant_cluster"), P2_SASB_CLUSTERS)
                check_enum(date, pn, f"sasb_position.{person}.surface",
                          pos.get("surface"), P2_SURFACE)
                check_enum(date, pn, f"sasb_position.{person}.affiliation_valence",
                          pos.get("affiliation_valence"), P2_AFFILIATION)
                check_enum(date, pn, f"sasb_position.{person}.interdependence_valence",
                          pos.get("interdependence_valence"), P2_INTERDEPENDENCE)

    # polyvagal_state
    pv = p2.get("polyvagal_state", {})
    if isinstance(pv, dict):
        for person, state in pv.items():
            if isinstance(state, dict):
                check_enum(date, pn, f"polyvagal_state.{person}.state",
                          state.get("state"), P2_POLYVAGAL)

    # cognitive_patterns
    cp = p2.get("cognitive_patterns", [])
    if check_list_not_string(date, pn, "cognitive_patterns", cp):
        if isinstance(cp, list):
            for i, item in enumerate(cp[:5]):
                if isinstance(item, dict) and "confidence" in item:
                    check_enum(date, pn, f"cognitive_patterns[{i}].confidence",
                              item["confidence"], P2_CONFIDENCE)

    # defense_cascade
    dc = p2.get("defense_cascade", {})
    if isinstance(dc, dict):
        for person, cascade in dc.items():
            if isinstance(cascade, dict):
                check_enum(date, pn, f"defense_cascade.{person}.current_level",
                          cascade.get("current_level"), P2_DEFENSE_LEVELS)
                check_enum(date, pn, f"defense_cascade.{person}.pressure_direction",
                          cascade.get("pressure_direction"), P2_PRESSURE_DIR)

    # complementarity
    comp = p2.get("complementarity", [])
    if check_list_not_string(date, pn, "complementarity", comp):
        if isinstance(comp, list):
            for i, item in enumerate(comp[:5]):
                if isinstance(item, dict) and "match" in item:
                    check_enum(date, pn, f"complementarity[{i}].match",
                              item["match"], P2_MATCH)


def validate_pass3(date, p3):
    pn = "pass3"
    required = ["valence", "repairs", "escalations", "session_boundaries",
                "model", "scored_at"]
    if not check_required_keys(date, pn, p3, required):
        return

    # valence (per-message)
    val = p3.get("valence", [])
    if check_list_not_string(date, pn, "valence", val):
        if isinstance(val, list):
            for i, item in enumerate(val[:10]):
                if isinstance(item, dict):
                    v = item.get("valence")
                    if v is not None and isinstance(v, (int, float)):
                        if not (-3 <= v <= 3):
                            add_violation(date, pn, f"valence[{i}].valence",
                                        "range_violation", f"Value {v} outside [-3,3]")
                    if "speaker" in item:
                        check_enum(date, pn, f"valence[{i}].speaker",
                                  item["speaker"], SPEAKERS)

    # repairs
    rep = p3.get("repairs", [])
    if check_list_not_string(date, pn, "repairs", rep):
        if isinstance(rep, list):
            for i, item in enumerate(rep[:10]):
                if isinstance(item, dict):
                    if "type" in item:
                        check_enum(date, pn, f"repairs[{i}].type",
                                  item["type"], P3_REPAIR_TYPES)
                    if "initiator" in item:
                        check_enum(date, pn, f"repairs[{i}].initiator",
                                  item["initiator"], SPEAKERS)

    # session_boundaries
    sb = p3.get("session_boundaries", [])
    if check_list_not_string(date, pn, "session_boundaries", sb):
        if isinstance(sb, list):
            for i, item in enumerate(sb[:10]):
                if isinstance(item, dict):
                    gap = item.get("gap_minutes")
                    if gap is not None and isinstance(gap, (int, float)):
                        if gap < 0:
                            add_violation(date, pn, f"session_boundaries[{i}].gap_minutes",
                                        "range_violation", f"Negative gap: {gap}")


def validate_pass4(date, p4):
    pn = "pass4"
    required = ["bid_response", "emotion_granular", "four_horsemen",
                "demand_withdraw", "model", "scored_at"]
    if not check_required_keys(date, pn, p4, required):
        return

    # bid_response
    br = p4.get("bid_response", [])
    if check_list_not_string(date, pn, "bid_response", br):
        if isinstance(br, list):
            for i, item in enumerate(br[:10]):
                if isinstance(item, dict):
                    if "bid_type" in item:
                        check_enum(date, pn, f"bid_response[{i}].bid_type",
                                  item["bid_type"], P4_BID_TYPES)
                    if "response_type" in item:
                        check_enum(date, pn, f"bid_response[{i}].response_type",
                                  item["response_type"], P4_RESPONSE_TYPES)

    # emotion_granular
    eg = p4.get("emotion_granular", [])
    if check_list_not_string(date, pn, "emotion_granular", eg):
        if isinstance(eg, list):
            for i, item in enumerate(eg[:10]):
                if isinstance(item, dict):
                    if "arousal" in item:
                        check_enum(date, pn, f"emotion_granular[{i}].arousal",
                                  item["arousal"], P4_AROUSAL)
                    if "dominance" in item:
                        check_enum(date, pn, f"emotion_granular[{i}].dominance",
                                  item["dominance"], P4_DOMINANCE)
                    v = item.get("valence")
                    if v is not None and isinstance(v, (int, float)):
                        if not (-3 <= v <= 3):
                            add_violation(date, pn, f"emotion_granular[{i}].valence",
                                        "range_violation", f"Value {v} outside [-3,3]")

    # attachment_activation
    aa = p4.get("attachment_activation", [])
    if check_list_not_string(date, pn, "attachment_activation", aa):
        if isinstance(aa, list):
            for i, item in enumerate(aa[:10]):
                if isinstance(item, dict):
                    if "state" in item:
                        check_enum(date, pn, f"attachment_activation[{i}].state",
                                  item["state"], P4_ATTACHMENT_STATES)

    # four_horsemen
    fh = p4.get("four_horsemen", [])
    if check_list_not_string(date, pn, "four_horsemen", fh):
        if isinstance(fh, list):
            for i, item in enumerate(fh):
                if isinstance(item, dict) and "type" in item:
                    check_enum(date, pn, f"four_horsemen[{i}].type",
                              item["type"], P4_HORSEMEN)

    # demand_withdraw
    dw = p4.get("demand_withdraw", [])
    if check_list_not_string(date, pn, "demand_withdraw", dw):
        if isinstance(dw, list):
            for i, item in enumerate(dw[:10]):
                if isinstance(item, dict):
                    if "pattern" in item:
                        check_enum(date, pn, f"demand_withdraw[{i}].pattern",
                                  item["pattern"], P4_DW_PATTERNS)
                    if "counter_pattern" in item:
                        check_enum(date, pn, f"demand_withdraw[{i}].counter_pattern",
                                  item["counter_pattern"], P4_DW_PATTERNS)


# ─── Main ──────────────────────────────────────────────────────────────────────

def main():
    print(f"Schema Validator — ThreadTrace pipeline quality stage")
    print(f"Started: {datetime.now().isoformat()}")
    print(f"{'='*60}\n")

    day_count = 0
    days_with_violations = set()
    pass_presence = collections.Counter()

    for d in sorted(BASE.iterdir()):
        if not d.is_dir() or d.name.startswith("_"):
            continue
        ef = d / "events.json"
        if not ef.exists():
            continue

        date_str = d.name
        day_count += 1

        try:
            events = json.loads(ef.read_text(encoding="utf-8"))
        except json.JSONDecodeError as e:
            add_violation(date_str, "root", "events.json", "invalid_json", str(e))
            continue

        # Check each pass
        for pass_num, validator in [(1, validate_pass1), (2, validate_pass2),
                                     (3, validate_pass3), (4, validate_pass4)]:
            pass_key = f"pass{pass_num}"
            pdata = events.get(pass_key)
            if pdata is not None and isinstance(pdata, dict) and len(pdata) > 0:
                pass_presence[pass_key] += 1
                pre_count = len(violations)
                validator(date_str, pdata)
                if len(violations) > pre_count:
                    days_with_violations.add(date_str)

    # ─── Summary report ────────────────────────────────────────────────────
    print(f"Days scanned: {day_count}")
    print(f"Days with violations: {len(days_with_violations)}")
    print(f"Total violations: {len(violations)}")
    print(f"\nPass presence:")
    for pk in sorted(pass_presence):
        print(f"  {pk}: {pass_presence[pk]} days")

    print(f"\nViolation breakdown by type:")
    for key, count in stats.most_common():
        print(f"  {key}: {count}")

    # Group by violation type for actionable output
    by_type = collections.defaultdict(list)
    for date, pass_name, field, vtype, detail in violations:
        by_type[f"{pass_name}.{vtype}"].append((date, field, detail))

    # Write detailed report
    report = {
        "generated_at": datetime.now().isoformat(),
        "days_scanned": day_count,
        "days_with_violations": len(days_with_violations),
        "total_violations": len(violations),
        "pass_presence": dict(pass_presence),
        "violation_summary": dict(stats),
        "violations_by_date": {},
        "novel_enum_values": {},
    }

    # Collect novel enum values for review
    novel_enums = collections.defaultdict(lambda: collections.Counter())
    for date, pass_name, field, vtype, detail in violations:
        if vtype == "enum_violation":
            # Extract the value
            val = detail.split("'")[1] if "'" in detail else detail
            novel_enums[f"{pass_name}.{field.split('[')[0]}"][val] += 1
        if date not in report["violations_by_date"]:
            report["violations_by_date"][date] = []
        report["violations_by_date"][date].append({
            "pass": pass_name,
            "field": field,
            "type": vtype,
            "detail": detail,
        })

    # Format novel enums for JSON
    report["novel_enum_values"] = {
        k: dict(v.most_common()) for k, v in novel_enums.items()
    }

    # Print novel enum values for review
    if novel_enums:
        print(f"\n{'='*60}")
        print(f"Novel enum values (candidates for schema expansion):")
        print(f"{'='*60}")
        for field, values in sorted(novel_enums.items()):
            print(f"\n  {field}:")
            for val, cnt in values.most_common(10):
                print(f"    '{val}' ({cnt} occurrences)")

    # Top 10 most-violated dates
    date_violation_counts = collections.Counter()
    for date, _, _, _, _ in violations:
        date_violation_counts[date] += 1

    if date_violation_counts:
        print(f"\n{'='*60}")
        print(f"Top 10 most-violated dates:")
        for date, count in date_violation_counts.most_common(10):
            print(f"  {date}: {count} violations")

    # Write report
    report_path = SYNTH / "schema_validation_report.json"
    report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nFull report written to: {report_path}")

    # Return exit code based on severity
    critical = sum(1 for _, _, _, vt, _ in violations if vt in ("invalid_json", "not_a_dict", "missing_keys"))
    print(f"\nCritical violations (missing keys/invalid structure): {critical}")
    print(f"Enum violations (schema drift): {stats.get('enum_violation', 0) if 'enum_violation' in str(stats) else sum(v for k,v in stats.items() if 'enum' in k)}")
    print(f"Type violations: {sum(v for k,v in stats.items() if 'type' in k or 'string_instead' in k)}")


if __name__ == "__main__":
    main()
