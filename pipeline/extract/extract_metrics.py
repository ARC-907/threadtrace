r"""
Metrics Extraction -- Flatten every dated events.json into a navigable dataset.

Produces:
  <corpus_root>/_synthesis/metrics_daily.csv   -- one row per date, ~60 columns
  <corpus_root>/_synthesis/metrics_daily.json  -- same data in JSON for programmatic access
  <corpus_root>/_synthesis/period_flags.json   -- flagged periods of notable change
  <corpus_root>/_synthesis/summary_stats.txt   -- quick-look aggregate statistics

Stage of the ThreadTrace Correspondence Intelligence pipeline.
"""
import csv
import json
import statistics
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root, party_name

ORGANIZED = corpus_root()
OUT_DIR = ORGANIZED / "_synthesis"
OUT_DIR.mkdir(parents=True, exist_ok=True)

# ── Helpers ──────────────────────────────────────────────────────────────

def safe_get(d, *keys, default=None):
    """Nested dict access."""
    for k in keys:
        if isinstance(d, dict):
            d = d.get(k)
        else:
            return default
    return d if d is not None else default


def count_speech_acts(acts, speaker):
    """Count speech act types for a speaker."""
    counts = Counter()
    total = 0
    for a in acts:
        if not isinstance(a, dict):
            continue
        if (a.get("speaker") or "").lower() == speaker.lower():
            counts[a.get("act_type") or "unknown"] += 1
            total += 1
    return counts, total


def count_topic_responses(topics, speaker_as_responder):
    """Count topic selectivity response types where speaker is the responder."""
    counts = Counter()
    total = 0
    for t in topics:
        if not isinstance(t, dict):
            continue
        # stimulus_speaker is who asked; the OTHER person responds
        stim_speaker = (t.get("stimulus_speaker") or "").lower()
        if stim_speaker != speaker_as_responder.lower():
            # This means the responder IS speaker_as_responder
            counts[t.get("response_type", "unknown")] += 1
            total += 1
    return counts, total


def pct(count, total):
    """Safe percentage."""
    return round(100 * count / total, 1) if total > 0 else 0.0


# ── Main extraction ─────────────────────────────────────────────────────

def extract_all():
    rows = []
    
    for d in sorted(ORGANIZED.iterdir()):
        if not d.is_dir() or d.name.startswith("_"):
            continue
        ef = d / "events.json"
        if not ef.exists():
            continue
        
        try:
            ev = json.loads(ef.read_text(encoding="utf-8"))
        except Exception:
            continue
        
        date_str = d.name
        
        try:
            row = _extract_one(ev, d, date_str)
            rows.append(row)
        except Exception as e:
            print(f"  WARN: {date_str} extraction error: {e}")
            continue
    
    return rows


def _extract_one(ev, d, date_str):
        # Load messages for count.
        # direction "to" = outbound = Party B (primary / corpus owner)
        # direction "from" = inbound = Party A (counterparty)
        mf = d / "messages.json"
        msg_count = 0
        substantive_count = 0
        party_b_msgs = 0
        party_a_msgs = 0
        if mf.exists():
            try:
                md = json.loads(mf.read_text(encoding="utf-8"))
                msgs = md.get("messages", []) if isinstance(md, dict) else md
                msg_count = len(msgs)
                for m in msgs:
                    body = m.get("body", "")
                    if m.get("direction") not in ("from", "to"):
                        continue
                    if body and any(body.startswith(p) for p in
                                   ("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned")):
                        continue
                    substantive_count += 1
                    if m.get("direction") == "to":
                        party_b_msgs += 1
                    else:
                        party_a_msgs += 1
            except Exception:
                pass

        row = {
            "date": date_str,
            "msg_count": msg_count,
            "substantive_count": substantive_count,
            "party_b_msgs": party_b_msgs,
            "party_a_msgs": party_a_msgs,
            "msg_ratio_party_b": pct(party_b_msgs, substantive_count),
        }

        # ── Latency metrics ──
        lm = ev.get("latency_metrics", {})
        row["response_pairs"] = lm.get("response_pairs", 0)
        row["initiator"] = lm.get("initiator", "")
        party_b_resp = lm.get("party_b_response_stats") or {}
        party_a_resp = lm.get("party_a_response_stats") or {}
        row["party_b_resp_mean_min"] = party_b_resp.get("mean_minutes", None)
        row["party_b_resp_median_min"] = party_b_resp.get("median_minutes", None)
        row["party_a_resp_mean_min"] = party_a_resp.get("mean_minutes", None)
        row["party_a_resp_median_min"] = party_a_resp.get("median_minutes", None)
        row["party_b_burst_avg"] = lm.get("party_b_burst_avg", None)
        row["party_a_burst_avg"] = lm.get("party_a_burst_avg", None)

        # ── Pass 1: Mechanical ──
        p1 = ev.get("pass1", {})
        
        # Speech acts
        speech_acts = p1.get("speech_acts", [])
        if not isinstance(speech_acts, list):
            speech_acts = []
        for person in ["party_a", "party_b"]:
            counts, total = count_speech_acts(speech_acts, person)
            for act in ["assertive", "directive", "commissive", "expressive", "declarative"]:
                row[f"{person}_sa_{act}_pct"] = pct(counts.get(act, 0), total)
            row[f"{person}_sa_total"] = total

        # Gricean compliance
        for person in ["party_a", "party_b"]:
            gc = safe_get(p1, "gricean_compliance", person, default={})
            for maxim in ["quantity", "quality", "relation", "manner"]:
                row[f"{person}_gricean_{maxim}"] = gc.get(maxim, None)
            # Compute average
            vals = [gc.get(m) for m in ["quantity", "quality", "relation", "manner"] if gc.get(m) is not None]
            row[f"{person}_gricean_avg"] = round(statistics.mean(vals), 2) if vals else None
        
        # Topic selectivity
        topic_sel = p1.get("topic_selectivity", [])
        if not isinstance(topic_sel, list):
            topic_sel = []
        for person in ["party_a", "party_b"]:
            counts, total = count_topic_responses(topic_sel, person)
            for rtype in ["engaged", "acknowledged", "deflected", "ignored"]:
                row[f"{person}_ts_{rtype}_pct"] = pct(counts.get(rtype, 0), total)
            row[f"{person}_ts_total"] = total
        
        # Adjacency pairs
        adj_pairs = p1.get("adjacency_pairs", [])
        if not isinstance(adj_pairs, list):
            adj_pairs = []
        adj_counts = Counter((a.get("pair_type") or "unknown") for a in adj_pairs if isinstance(a, dict))
        adj_total = len(adj_pairs)
        for ptype in ["preferred", "dispreferred", "insertion", "absent"]:
            row[f"adj_{ptype}_pct"] = pct(adj_counts.get(ptype, 0), adj_total)
        row["adj_total"] = adj_total
        
        # Defense mechanisms
        for person in ["party_a", "party_b"]:
            dms = safe_get(p1, "defense_mechanisms", person, default=[])
            if isinstance(dms, list):
                row[f"{person}_p1_defense_count"] = len(dms)
                levels = Counter((dm.get("level") or "unknown") for dm in dms if isinstance(dm, dict))
                for lv in ["pathological", "immature", "neurotic", "mature"]:
                    row[f"{person}_p1_defense_{lv}"] = levels.get(lv, 0)
                # Most common mechanism
                mechs = [dm.get("mechanism", "") for dm in dms]
                row[f"{person}_p1_top_mechanism"] = Counter(mechs).most_common(1)[0][0] if mechs else ""
            else:
                row[f"{person}_p1_defense_count"] = 0
                for lv in ["pathological", "immature", "neurotic", "mature"]:
                    row[f"{person}_p1_defense_{lv}"] = 0
                row[f"{person}_p1_top_mechanism"] = ""
        
        # Linguistic features
        for person in ["party_a", "party_b"]:
            lf = safe_get(p1, "linguistic_features", person, default={})
            row[f"{person}_pronoun"] = lf.get("pronoun_pattern", "")
            row[f"{person}_hedging"] = lf.get("hedging_frequency", "")
            row[f"{person}_certainty"] = lf.get("certainty_markers", "")
            row[f"{person}_register"] = lf.get("register", "")
            row[f"{person}_vocab"] = lf.get("vocabulary_complexity", "")
        
        # ── Pass 2: Interpretive ──
        p2 = ev.get("pass2", {})
        
        # SASB
        for person in ["party_a", "party_b"]:
            sasb = safe_get(p2, "sasb_position", person, default={})
            row[f"{person}_sasb_cluster"] = sasb.get("dominant_cluster", "")
            row[f"{person}_sasb_surface"] = sasb.get("surface", "")
            row[f"{person}_sasb_secondary"] = sasb.get("secondary_cluster", "") or ""
            row[f"{person}_sasb_affil"] = sasb.get("affiliation_valence", "")
            row[f"{person}_sasb_interdep"] = sasb.get("interdependence_valence", "")
        
        # Polyvagal
        for person in ["party_a", "party_b"]:
            pv = safe_get(p2, "polyvagal_state", person, default={})
            row[f"{person}_polyvagal"] = pv.get("state", "")
        
        # Defense cascade
        for person in ["party_a", "party_b"]:
            dc = safe_get(p2, "defense_cascade", person, default={})
            row[f"{person}_cascade_level"] = dc.get("current_level", "")
            row[f"{person}_cascade_mechanism"] = dc.get("dominant_mechanism", "") or ""
            row[f"{person}_cascade_direction"] = dc.get("pressure_direction", "")
            row[f"{person}_cascade_predicted"] = dc.get("predicted_next", "") or ""
        
        # Discourse markers
        for person in ["party_a", "party_b"]:
            dm = safe_get(p2, "discourse_markers", person, default={})
            row[f"{person}_epistemic"] = dm.get("epistemic_stance", "")
            row[f"{person}_distancing"] = dm.get("distancing_language", "") or ""
        
        # Complementarity
        comp = p2.get("complementarity", [])
        if isinstance(comp, list) and comp:
            comp_matches = Counter(c.get("match", "unknown") for c in comp if isinstance(c, dict))
            comp_total = sum(comp_matches.values())
            row["complementary_pct"] = pct(comp_matches.get("complementary", 0), comp_total)
            row["anti_complementary_pct"] = pct(comp_matches.get("anti-complementary", 0) + comp_matches.get("anti_complementary", 0), comp_total)
            row["partial_complementary_pct"] = pct(comp_matches.get("partial", 0), comp_total)
            row["complementarity_events"] = comp_total
        else:
            row["complementary_pct"] = None
            row["anti_complementary_pct"] = None
            row["partial_complementary_pct"] = None
            row["complementarity_events"] = 0
        
        # Cognitive patterns
        cog = p2.get("cognitive_patterns", [])
        if isinstance(cog, list):
            row["cognitive_pattern_count"] = len(cog)
            for person in ["party_a", "party_b"]:
                row[f"{person}_cognitive_patterns"] = sum(1 for c in cog if isinstance(c, dict) and c.get("party", "").lower() == person)
        else:
            row["cognitive_pattern_count"] = 0
            for person in ["party_a", "party_b"]:
                row[f"{person}_cognitive_patterns"] = 0
        
        # CBCA markers
        for person in ["party_a", "party_b"]:
            cbca = safe_get(p2, "cbca_markers", person, default=[])
            row[f"{person}_cbca_count"] = len(cbca) if isinstance(cbca, list) else 0
        
        # ── Pass 3: Dynamics ──
        p3 = ev.get("pass3", {})
        
        # Valence
        valence_data = p3.get("valence", [])
        if isinstance(valence_data, list) and valence_data:
            all_vals = [v.get("valence", 0) for v in valence_data if isinstance(v, dict)]
            row["valence_mean"] = round(statistics.mean(all_vals), 3) if all_vals else None
            row["valence_std"] = round(statistics.stdev(all_vals), 3) if len(all_vals) > 1 else 0
            row["valence_min"] = min(all_vals) if all_vals else None
            row["valence_max"] = max(all_vals) if all_vals else None
            
            # Per-person valence
            for person in ["party_a", "party_b"]:
                pvals = [v.get("valence", 0) for v in valence_data 
                         if isinstance(v, dict) and v.get("speaker", "").lower() == person]
                row[f"{person}_valence_mean"] = round(statistics.mean(pvals), 3) if pvals else None
                row[f"{person}_valence_count"] = len(pvals)
            
            # Sentiment distribution
            neg2 = sum(1 for v in all_vals if v == -2)
            neg1 = sum(1 for v in all_vals if v == -1)
            zero = sum(1 for v in all_vals if v == 0)
            pos1 = sum(1 for v in all_vals if v == 1)
            pos2 = sum(1 for v in all_vals if v == 2)
            total_v = len(all_vals)
            row["pct_strongly_negative"] = pct(neg2, total_v)
            row["pct_negative"] = pct(neg1, total_v)
            row["pct_neutral"] = pct(zero, total_v)
            row["pct_positive"] = pct(pos1, total_v)
            row["pct_strongly_positive"] = pct(pos2, total_v)
            row["pct_any_negative"] = pct(neg2 + neg1, total_v)
            row["pct_any_positive"] = pct(pos1 + pos2, total_v)
        else:
            for k in ["valence_mean", "valence_std", "valence_min", "valence_max",
                       "party_a_valence_mean", "party_b_valence_mean",
                       "party_a_valence_count", "party_b_valence_count",
                       "pct_strongly_negative", "pct_negative", "pct_neutral",
                       "pct_positive", "pct_strongly_positive",
                       "pct_any_negative", "pct_any_positive"]:
                row[k] = None
        
        # Repairs
        repairs = p3.get("repairs", [])
        if isinstance(repairs, list):
            row["repair_count"] = len(repairs)
            row["repair_success_count"] = sum(1 for r in repairs if isinstance(r, dict) and r.get("success"))
            row["repair_success_rate"] = pct(row["repair_success_count"], row["repair_count"])
            for person in ["party_a", "party_b"]:
                row[f"{person}_repair_initiated"] = sum(1 for r in repairs 
                                                        if isinstance(r, dict) and r.get("initiator", "").lower() == person)
            repair_types = Counter(r.get("type", "") for r in repairs if isinstance(r, dict))
            row["repair_types"] = "|".join(f"{k}:{v}" for k, v in repair_types.most_common())
        else:
            row["repair_count"] = 0
            row["repair_success_count"] = 0
            row["repair_success_rate"] = 0
            row["party_a_repair_initiated"] = 0
            row["party_b_repair_initiated"] = 0
            row["repair_types"] = ""
        
        # Escalations
        escalations = p3.get("escalations", [])
        if isinstance(escalations, list):
            row["escalation_count"] = len(escalations)
            if escalations:
                lengths = [e.get("length", 0) for e in escalations if isinstance(e, dict)]
                peaks = [e.get("peak_valence", 0) for e in escalations if isinstance(e, dict)]
                row["escalation_avg_length"] = round(statistics.mean(lengths), 1) if lengths else 0
                row["escalation_peak"] = min(peaks) if peaks else 0
            else:
                row["escalation_avg_length"] = 0
                row["escalation_peak"] = 0
        else:
            row["escalation_count"] = 0
            row["escalation_avg_length"] = 0
            row["escalation_peak"] = 0
        
        # Topic initiatives
        topics = p3.get("topic_initiatives", [])
        if isinstance(topics, list):
            row["topic_init_total"] = len(topics)
            for person in ["party_a", "party_b"]:
                row[f"{person}_topic_init"] = sum(1 for t in topics
                                                   if isinstance(t, dict) and t.get("speaker", "").lower() == person)
            row["topic_init_party_b_pct"] = pct(row["party_b_topic_init"], row["topic_init_total"])
        else:
            row["topic_init_total"] = 0
            row["party_a_topic_init"] = 0
            row["party_b_topic_init"] = 0
            row["topic_init_party_b_pct"] = 0
        
        # Session boundaries
        sessions = p3.get("session_boundaries", [])
        if isinstance(sessions, list):
            row["session_boundary_count"] = len(sessions)
            if sessions:
                gaps = [s.get("gap_minutes", 0) for s in sessions if isinstance(s, dict)]
                row["avg_gap_minutes"] = round(statistics.mean(gaps), 1) if gaps else 0
                row["max_gap_minutes"] = max(gaps) if gaps else 0
            else:
                row["avg_gap_minutes"] = 0
                row["max_gap_minutes"] = 0
        else:
            row["session_boundary_count"] = 0
            row["avg_gap_minutes"] = 0
            row["max_gap_minutes"] = 0
        
        # ── Pre-existing metadata ──
        row["daily_summary"] = ev.get("daily_summary", "")
        row["emotional_tone"] = json.dumps(ev.get("emotional_tone", {}))
        
        return row


def compute_rolling(rows, key, window=30):
    """Compute rolling average for a numeric key."""
    values = []
    dates = []
    for r in rows:
        v = r.get(key)
        if v is not None and v != "":
            try:
                values.append(float(v))
                dates.append(r["date"])
            except (ValueError, TypeError):
                pass
    
    rolling = []
    for i in range(len(values)):
        start = max(0, i - window + 1)
        window_vals = values[start:i + 1]
        rolling.append({
            "date": dates[i],
            "value": values[i],
            "rolling_avg": round(statistics.mean(window_vals), 3),
        })
    return rolling


def flag_periods(rows):
    """Identify notable periods based on metric shifts."""
    flags = []
    
    # Look for escalation clusters (3+ escalations in 7 days)
    for i, r in enumerate(rows):
        if r.get("escalation_count", 0) == 0:
            continue
        # Check surrounding 7 days
        window_start = max(0, i - 3)
        window_end = min(len(rows), i + 4)
        esc_sum = sum(rows[j].get("escalation_count", 0) for j in range(window_start, window_end))
        if esc_sum >= 3:
            flags.append({
                "date": r["date"],
                "flag": "escalation_cluster",
                "detail": f"{esc_sum} escalation events in 7-day window",
                "severity": "high" if esc_sum >= 5 else "moderate",
            })
    
    # Valence drops (30-day rolling drops below -0.3)
    valence_rolling = compute_rolling(rows, "valence_mean", 30)
    for i, vr in enumerate(valence_rolling):
        if vr["rolling_avg"] < -0.3:
            flags.append({
                "date": vr["date"],
                "flag": "sustained_negative_valence",
                "detail": f"30-day rolling valence: {vr['rolling_avg']}",
                "severity": "high" if vr["rolling_avg"] < -0.5 else "moderate",
            })
    
    # Gricean collapse (either party drops below 1.5 avg)
    for r in rows:
        for person in ["party_a", "party_b"]:
            avg = r.get(f"{person}_gricean_avg")
            if avg is not None and avg < 1.5:
                flags.append({
                    "date": r["date"],
                    "flag": f"{person}_gricean_collapse",
                    "detail": f"{person} Gricean avg: {avg}",
                    "severity": "high" if avg < 1.0 else "moderate",
                })
    
    # Defense mechanism escalation (pathological or immature count >= 2)
    for r in rows:
        for person in ["party_a", "party_b"]:
            path = r.get(f"{person}_p1_defense_pathological", 0)
            imm = r.get(f"{person}_p1_defense_immature", 0)
            if path + imm >= 2:
                flags.append({
                    "date": r["date"],
                    "flag": f"{person}_defense_escalation",
                    "detail": f"{person}: {path} pathological, {imm} immature defense mechanisms",
                    "severity": "high" if path >= 2 else "moderate",
                })
    
    # Polyvagal state shifts to sympathetic/dorsal
    for r in rows:
        for person in ["party_a", "party_b"]:
            state = r.get(f"{person}_polyvagal", "")
            if state in ("sympathetic", "dorsal_vagal"):
                flags.append({
                    "date": r["date"],
                    "flag": f"{person}_polyvagal_dysregulation",
                    "detail": f"{person} in {state} state",
                    "severity": "high" if state == "dorsal_vagal" else "moderate",
                })
    
    # High anti-complementarity (>50%)
    for r in rows:
        ac = r.get("anti_complementary_pct")
        if ac is not None and ac > 50:
            flags.append({
                "date": r["date"],
                "flag": "high_anti_complementarity",
                "detail": f"{ac}% anti-complementary interactions",
                "severity": "high" if ac > 75 else "moderate",
            })
    
    # Communication density drops (compare to 30-day window)
    msg_rolling = compute_rolling(rows, "substantive_count", 30)
    for i, mr in enumerate(msg_rolling):
        if i < 30:
            continue
        if mr["rolling_avg"] < 5 and mr["value"] > 0:
            flags.append({
                "date": mr["date"],
                "flag": "communication_withdrawal",
                "detail": f"30-day avg: {mr['rolling_avg']} msgs/day",
                "severity": "moderate",
            })
    
    # Deduplicate flags (same date + same flag type)
    seen = set()
    unique_flags = []
    for f in flags:
        key = (f["date"], f["flag"])
        if key not in seen:
            seen.add(key)
            unique_flags.append(f)
    
    return sorted(unique_flags, key=lambda x: x["date"])


def generate_summary(rows, flags):
    """Generate human-readable summary statistics."""
    name_a = party_name("party_a")
    name_b = party_name("party_b")

    lines = []
    lines.append("=" * 70)
    lines.append("THREADTRACE PIPELINE — AGGREGATE STATISTICS")
    lines.append(f"Generated: {datetime.now().isoformat()}")
    lines.append("=" * 70)

    total_dates = len(rows)
    total_msgs = sum(r["msg_count"] for r in rows)
    total_sub = sum(r["substantive_count"] for r in rows)
    total_a = sum(r["party_a_msgs"] for r in rows)
    total_b = sum(r["party_b_msgs"] for r in rows)
    date_range = f"{rows[0]['date']} → {rows[-1]['date']}" if rows else "N/A"

    lines.append("\nDATA SCOPE")
    lines.append(f"  Date range:          {date_range}")
    lines.append(f"  Total dates:         {total_dates}")
    lines.append(f"  Total messages:      {total_msgs:,}")
    lines.append(f"  Substantive msgs:    {total_sub:,}")
    lines.append(f"  {name_b} messages:   {total_b:,} ({pct(total_b, total_sub)}%)")
    lines.append(f"  {name_a} messages:   {total_a:,} ({pct(total_a, total_sub)}%)")

    # Valence summary
    vals = [r["valence_mean"] for r in rows if r.get("valence_mean") is not None]
    if vals:
        lines.append("\nVALENCE (message-level sentiment, -2 to +2)")
        lines.append(f"  Overall mean:        {statistics.mean(vals):.3f}")
        lines.append(f"  Overall median:      {statistics.median(vals):.3f}")
        lines.append(f"  Std dev:             {statistics.stdev(vals):.3f}")

        b_vals = [r["party_b_valence_mean"] for r in rows if r.get("party_b_valence_mean") is not None]
        a_vals = [r["party_a_valence_mean"] for r in rows if r.get("party_a_valence_mean") is not None]
        if b_vals:
            lines.append(f"  {name_b} mean valence: {statistics.mean(b_vals):.3f}")
        if a_vals:
            lines.append(f"  {name_a} mean valence: {statistics.mean(a_vals):.3f}")

        # Sentiment distribution
        all_neg = [r["pct_any_negative"] for r in rows if r.get("pct_any_negative") is not None]
        all_pos = [r["pct_any_positive"] for r in rows if r.get("pct_any_positive") is not None]
        if all_neg:
            lines.append(f"  Avg % negative msgs: {statistics.mean(all_neg):.1f}%")
        if all_pos:
            lines.append(f"  Avg % positive msgs: {statistics.mean(all_pos):.1f}%")

    # Gricean compliance
    lines.append("\nGRICEAN COMPLIANCE (cooperative communication, 0-3)")
    for key, label in [("party_a", name_a), ("party_b", name_b)]:
        avg_vals = [r[f"{key}_gricean_avg"] for r in rows if r.get(f"{key}_gricean_avg") is not None]
        if avg_vals:
            lines.append(f"  {label} avg:          {statistics.mean(avg_vals):.2f}")
            for maxim in ["quantity", "quality", "relation", "manner"]:
                mv = [r[f"{key}_gricean_{maxim}"] for r in rows if r.get(f"{key}_gricean_{maxim}") is not None]
                if mv:
                    lines.append(f"    {maxim:10s}:      {statistics.mean(mv):.2f}")

    # Speech acts
    lines.append("\nSPEECH ACT DISTRIBUTION (Searle classification)")
    for key, label in [("party_a", name_a), ("party_b", name_b)]:
        total_sa = sum(r.get(f"{key}_sa_total", 0) for r in rows)
        if total_sa > 0:
            lines.append(f"  {label} ({total_sa:,} total):")
            for act in ["assertive", "directive", "commissive", "expressive", "declarative"]:
                vals_a = [r.get(f"{key}_sa_{act}_pct", 0) for r in rows if r.get(f"{key}_sa_total", 0) > 0]
                if vals_a:
                    lines.append(f"    {act:12s}:    {statistics.mean(vals_a):.1f}% avg")

    # SASB clusters
    lines.append("\nSASB INTERPERSONAL POSITION (top 5 clusters)")
    for key, label in [("party_a", name_a), ("party_b", name_b)]:
        clusters = Counter(r.get(f"{key}_sasb_cluster", "") for r in rows)
        clusters.pop("", None)
        if clusters:
            lines.append(f"  {label}:")
            for cluster, count in clusters.most_common(5):
                c_str = str(cluster or 'unknown')[:20]
                lines.append(f"    {c_str:20s}: {count:4d} days ({pct(count, total_dates)}%)")

    # Polyvagal
    lines.append("\nPOLYVAGAL STATE DISTRIBUTION")
    for key, label in [("party_a", name_a), ("party_b", name_b)]:
        states = Counter(r.get(f"{key}_polyvagal", "") for r in rows)
        states.pop("", None)
        if states:
            lines.append(f"  {label}:")
            for state, count in states.most_common():
                s_str = str(state or 'unknown')[:20]
                lines.append(f"    {s_str:20s}: {count:4d} days ({pct(count, total_dates)}%)")

    # Defense mechanisms
    lines.append("\nDEFENSE MECHANISMS")
    for key, label in [("party_a", name_a), ("party_b", name_b)]:
        total_def = sum(r.get(f"{key}_p1_defense_count", 0) for r in rows)
        path_total = sum(r.get(f"{key}_p1_defense_pathological", 0) for r in rows)
        imm_total = sum(r.get(f"{key}_p1_defense_immature", 0) for r in rows)
        neur_total = sum(r.get(f"{key}_p1_defense_neurotic", 0) for r in rows)
        mat_total = sum(r.get(f"{key}_p1_defense_mature", 0) for r in rows)
        if total_def > 0:
            lines.append(f"  {label} ({total_def} total instances):")
            lines.append(f"    Pathological:       {path_total} ({pct(path_total, total_def)}%)")
            lines.append(f"    Immature:           {imm_total} ({pct(imm_total, total_def)}%)")
            lines.append(f"    Neurotic:           {neur_total} ({pct(neur_total, total_def)}%)")
            lines.append(f"    Mature:             {mat_total} ({pct(mat_total, total_def)}%)")
            # Top mechanisms
            mechs = Counter(r.get(f"{key}_p1_top_mechanism", "") for r in rows if r.get(f"{key}_p1_defense_count", 0) > 0)
            mechs.pop("", None)
            if mechs:
                lines.append("    Top mechanisms:")
                for mech, count in mechs.most_common(5):
                    m_str = str(mech or 'unknown')[:25]
                    lines.append(f"      {m_str:25s}: {count:4d} days")

    # Repairs & Escalations
    total_repairs = sum(r.get("repair_count", 0) for r in rows)
    total_repair_success = sum(r.get("repair_success_count", 0) for r in rows)
    total_esc = sum(r.get("escalation_count", 0) for r in rows)

    lines.append("\nCONFLICT & REPAIR DYNAMICS")
    lines.append(f"  Total repairs:        {total_repairs}")
    lines.append(f"  Successful repairs:   {total_repair_success} ({pct(total_repair_success, total_repairs)}%)")
    b_rep = sum(r.get("party_b_repair_initiated", 0) for r in rows)
    a_rep = sum(r.get("party_a_repair_initiated", 0) for r in rows)
    lines.append(f"  {name_b}-initiated:   {b_rep}")
    lines.append(f"  {name_a}-initiated:   {a_rep}")
    lines.append(f"  Total escalations:    {total_esc}")
    esc_dates = sum(1 for r in rows if r.get("escalation_count", 0) > 0)
    lines.append(f"  Days with escalation: {esc_dates} ({pct(esc_dates, total_dates)}%)")

    # Complementarity
    comp_dates = [r for r in rows if r.get("complementarity_events", 0) > 0]
    if comp_dates:
        avg_comp = statistics.mean([r["complementary_pct"] for r in comp_dates if r.get("complementary_pct") is not None])
        avg_anti = statistics.mean([r["anti_complementary_pct"] for r in comp_dates if r.get("anti_complementary_pct") is not None])
        lines.append("\nCOMPLEMENTARITY (SASB predicted vs actual response)")
        lines.append(f"  Avg complementary:    {avg_comp:.1f}%")
        lines.append(f"  Avg anti-complement.: {avg_anti:.1f}%")

    # Topic initiative
    b_ti = sum(r.get("party_b_topic_init", 0) for r in rows)
    a_ti = sum(r.get("party_a_topic_init", 0) for r in rows)
    total_ti = b_ti + a_ti
    if total_ti > 0:
        lines.append("\nTOPIC INITIATIVE (who drives conversation)")
        lines.append(f"  {name_b}:               {b_ti} ({pct(b_ti, total_ti)}%)")
        lines.append(f"  {name_a}:               {a_ti} ({pct(a_ti, total_ti)}%)")
    
    # Period flags summary
    if flags:
        flag_counts = Counter(f["flag"] for f in flags)
        high_sev = sum(1 for f in flags if f["severity"] == "high")
        lines.append(f"\nFLAGGED PERIODS ({len(flags)} total flags, {high_sev} high-severity)")
        for flag_type, count in flag_counts.most_common():
            lines.append(f"  {flag_type:35s}: {count:4d} occurrences")
        
        # Top 10 most flagged dates
        date_flags = Counter(f["date"] for f in flags)
        lines.append("\n  Most-flagged dates:")
        for date, count in date_flags.most_common(15):
            detail = "; ".join(f["flag"] for f in flags if f["date"] == date)
            lines.append(f"    {date}: {count} flags — {detail}")
    
    lines.append("\n" + "=" * 70)
    return "\n".join(lines)


def main():
    print("Extracting metrics from all dates...", flush=True)
    rows = extract_all()
    print(f"Extracted {len(rows)} dates", flush=True)
    
    # Write CSV
    if rows:
        csv_path = OUT_DIR / "metrics_daily.csv"
        # Exclude long text fields from CSV
        csv_exclude = {"daily_summary", "emotional_tone"}
        fieldnames = [k for k in rows[0].keys() if k not in csv_exclude]
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
        print(f"CSV: {csv_path} ({len(fieldnames)} columns)")
    
    # Write JSON
    json_path = OUT_DIR / "metrics_daily.json"
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=1)
    print(f"JSON: {json_path}")
    
    # Flag periods
    print("Flagging notable periods...", flush=True)
    flags = flag_periods(rows)
    flags_path = OUT_DIR / "period_flags.json"
    with open(flags_path, "w", encoding="utf-8") as f:
        json.dump(flags, f, indent=1)
    print(f"Flags: {len(flags)} flags written to {flags_path}")
    
    # Generate summary
    print("Generating summary statistics...", flush=True)
    summary = generate_summary(rows, flags)
    summary_path = OUT_DIR / "summary_stats.txt"
    with open(summary_path, "w", encoding="utf-8") as f:
        f.write(summary)
    print(f"Summary: {summary_path}")
    print()
    print(summary)


if __name__ == "__main__":
    main()
