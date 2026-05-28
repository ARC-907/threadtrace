r"""
Pass 4 -- Extraction Pipeline

Reads pass4 enrichment data from every dated events.json file and produces:
  1. pass4_daily_metrics.csv     -- Per-date aggregates (~45 columns)
  2. pass4_bid_response_trajectories.csv -- Rolling 30-day bid-response ratios
  3. pass4_topic_timelines.csv   -- Per-month topic prevalence percentages
  4. pass4_horsemen_events.json  -- Every Four Horsemen instance with context
  5. pass4_attachment_events.json -- All attachment activation events

Includes taxonomy normalization for dates with non-canonical labels.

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
from _config import corpus_root

ORGANIZED = corpus_root()
OUT_DIR = ORGANIZED / "_synthesis"
OUT_DIR.mkdir(parents=True, exist_ok=True)

# ── Taxonomy Normalization Maps ─────────────────────────────────────────
#
# Pass 4 was coded by 5+ models across 1,018 dates.  Some models produced
# synonym labels outside the canonical 11-category topic taxonomy and
# 7-value demand-withdraw pattern set.  These maps collapse them.

TOPIC_CANONICAL = {
    # 12 canonical labels (pass-through)
    "logistics", "decisions", "deliverables", "escalation", "plans",
    "conflict", "status", "meta", "health", "finance",
    "external_events", "other",
}

TOPIC_MAP = {
    # Non-canonical → canonical (covers historical model output)
    "practical":          "logistics",
    "pets":               "other",
    "pet":                "other",
    "dog":                "other",
    "attention":          "other",
    "gaming":             "other",
    "work":               "external_events",
    "work_issues":        "external_events",
    "work_conflict":      "conflict",
    "career":             "external_events",
    "family":             "external_events",
    "hobby":              "other",
    "hobbies":            "other",
    "play":               "other",
    "safety":             "other",
    "metacommunication":  "meta",
    "greeting":           "other",
    "emotional":          "escalation",
    "defensiveness":      "conflict",
    "boundary_setting":   "meta",
    # Pre-v1.0 relationship-coded labels (legacy data)
    "relationship_meta":  "meta",
    "emotional_disclosure": "escalation",
    "affection":          "other",
    "humor":              "other",
    "humor_play":         "other",
}

DW_PATTERN_CANONICAL = {
    "demand", "withdraw", "engage", "deflect",
    "stonewall", "pursue", "accommodate",
}

DW_PATTERN_MAP = {
    "criticism":  "demand",
    "criticize":  "demand",
    "inquiry":    "demand",
    "defend":     "deflect",
    "turn_toward":"engage",
    "none":       None,     # drop
    "":           None,     # drop
}

AA_STATE_CANONICAL = {
    "secure_base", "hyperactivating", "deactivating",
    "disorganized", "not_activated",
}

FH_MARKER_CANONICAL = {
    "criticism", "contempt", "defensiveness", "stonewalling",
}

META_TYPE_CANONICAL = {
    "process_comment", "rule_invocation", "relationship_definition",
    "boundary_setting", "accusation", "reflection",
}


def normalize_topic(raw):
    """Normalize a topic label to the canonical 11-category taxonomy."""
    if raw is None:
        return "other"
    raw = str(raw).lower().strip()
    if raw in TOPIC_CANONICAL:
        return raw
    return TOPIC_MAP.get(raw, "other")


def normalize_dw_pattern(raw):
    """Normalize demand-withdraw pattern/counter_pattern to canonical set."""
    if raw is None:
        return None
    raw = str(raw).lower().strip()
    if raw in DW_PATTERN_CANONICAL:
        return raw
    return DW_PATTERN_MAP.get(raw)  # Returns None for unmappable


def normalize_aa_state(raw):
    """Normalize attachment activation state."""
    if raw is None:
        return "not_activated"
    raw = str(raw).lower().strip()
    if raw in AA_STATE_CANONICAL:
        return raw
    return "not_activated"


def normalize_fh_marker(raw):
    """Normalize Four Horsemen marker."""
    if raw is None:
        return None
    raw = str(raw).lower().strip()
    if raw in FH_MARKER_CANONICAL:
        return raw
    return raw  # Keep non-canonical for visibility


def normalize_meta_type(raw):
    """Normalize metacommunication type."""
    if raw is None:
        return None
    raw = str(raw).lower().strip()
    if raw in META_TYPE_CANONICAL:
        return raw
    return raw


def pct(count, total):
    """Safe percentage."""
    return round(100 * count / total, 1) if total > 0 else 0.0


# ── Per-Date Metric Extraction ──────────────────────────────────────────

def extract_daily(p4, date_str):
    """Extract one date's Pass 4 data into a flat row dict."""
    row = {
        "date": date_str,
        "p4_messages_coded": p4.get("messages_coded", 0),
        "p4_model": p4.get("model", "unknown"),
        "p4_inference_seconds": p4.get("inference_seconds", 0),
    }

    # ── Bid-Response ────────────────────────────────────────────────
    bids = p4.get("bid_response", [])
    if not isinstance(bids, list):
        bids = []

    bid_total = len(bids)
    row["p4_bid_total"] = bid_total

    resp_counts = Counter()
    party_a_bids = 0
    party_b_bids = 0
    party_a_resp_counts = Counter()
    party_b_resp_counts = Counter()

    for b in bids:
        if not isinstance(b, dict):
            continue
        rtype = (b.get("response_type") or "").lower().strip()
        resp_counts[rtype] += 1

        bidder = (b.get("bid_speaker") or "").lower()
        if bidder == "party_a":
            party_a_bids += 1
            party_a_resp_counts[rtype] += 1
        elif bidder == "party_b":
            party_b_bids += 1
            party_b_resp_counts[rtype] += 1

    for rt in ["turn_toward", "turn_away", "turn_against"]:
        row[f"p4_bid_{rt}"] = resp_counts.get(rt, 0)
        row[f"p4_bid_{rt}_pct"] = pct(resp_counts.get(rt, 0), bid_total)

    row["p4_party_a_bid_count"] = party_a_bids
    row["p4_party_b_bid_count"] = party_b_bids
    row["p4_party_a_bid_toward_pct"] = pct(party_a_resp_counts.get("turn_toward", 0), party_a_bids)
    row["p4_party_b_bid_toward_pct"] = pct(party_b_resp_counts.get("turn_toward", 0), party_b_bids)

    # ── Emotion Granular ────────────────────────────────────────────
    eg = p4.get("emotion_granular", [])
    if not isinstance(eg, list):
        eg = []

    eg_total = len(eg)
    row["p4_eg_total"] = eg_total

    all_valence = []
    party_a_valence = []
    party_b_valence = []
    arousal_counts = Counter()
    party_a_dom = Counter()
    party_b_dom = Counter()

    for item in eg:
        if not isinstance(item, dict):
            continue
        v = item.get("valence")
        if v is not None:
            try:
                v = int(v)
            except (ValueError, TypeError):
                try:
                    v = float(v)
                except (ValueError, TypeError):
                    v = None
        if v is not None:
            all_valence.append(v)
            speaker = (item.get("speaker") or "").lower()
            if speaker == "party_a":
                party_a_valence.append(v)
            elif speaker == "party_b":
                party_b_valence.append(v)

        arousal = (item.get("arousal") or "").lower().strip()
        if arousal in ("low", "medium", "high"):
            arousal_counts[arousal] += 1

        speaker = (item.get("speaker") or "").lower()
        dom = (item.get("dominance") or "").lower().strip()
        if dom in ("submissive", "neutral", "dominant"):
            if speaker == "party_a":
                party_a_dom[dom] += 1
            elif speaker == "party_b":
                party_b_dom[dom] += 1

    row["p4_eg_valence_mean"] = round(statistics.mean(all_valence), 3) if all_valence else None
    row["p4_eg_valence_std"] = round(statistics.stdev(all_valence), 3) if len(all_valence) > 1 else 0
    row["p4_party_a_eg_valence_mean"] = round(statistics.mean(party_a_valence), 3) if party_a_valence else None
    row["p4_party_b_eg_valence_mean"] = round(statistics.mean(party_b_valence), 3) if party_b_valence else None

    for a in ["low", "medium", "high"]:
        row[f"p4_eg_arousal_{a}_pct"] = pct(arousal_counts.get(a, 0), eg_total)

    party_a_dom_total = sum(party_a_dom.values())
    party_b_dom_total = sum(party_b_dom.values())
    for d in ["submissive", "neutral", "dominant"]:
        row[f"p4_party_a_dom_{d}_pct"] = pct(party_a_dom.get(d, 0), party_a_dom_total)
        row[f"p4_party_b_dom_{d}_pct"] = pct(party_b_dom.get(d, 0), party_b_dom_total)

    # ── Attachment Activation ───────────────────────────────────────
    aa = p4.get("attachment_activation", [])
    if not isinstance(aa, list):
        aa = []

    aa_total = len(aa)
    row["p4_aa_total"] = aa_total

    aa_state_counts = Counter()
    party_a_aa = Counter()
    party_b_aa = Counter()

    for item in aa:
        if not isinstance(item, dict):
            continue
        state = normalize_aa_state(item.get("state"))
        if state == "not_activated":
            continue  # sparse rubric -- only activated states stored
        aa_state_counts[state] += 1
        speaker = (item.get("speaker") or "").lower()
        if speaker == "party_a":
            party_a_aa[state] += 1
        elif speaker == "party_b":
            party_b_aa[state] += 1

    for s in ["secure_base", "hyperactivating", "deactivating", "disorganized"]:
        row[f"p4_aa_{s}"] = aa_state_counts.get(s, 0)

    row["p4_party_a_aa_total"] = sum(party_a_aa.values())
    row["p4_party_b_aa_total"] = sum(party_b_aa.values())
    row["p4_party_a_aa_hyperactivating"] = party_a_aa.get("hyperactivating", 0)
    row["p4_party_b_aa_deactivating"] = party_b_aa.get("deactivating", 0)
    row["p4_party_a_aa_secure_base"] = party_a_aa.get("secure_base", 0)
    row["p4_party_b_aa_secure_base"] = party_b_aa.get("secure_base", 0)

    # ── Topic Thread ────────────────────────────────────────────────
    tt = p4.get("topic_thread", [])
    if not isinstance(tt, list):
        tt = []

    tt_total = len(tt)
    row["p4_tt_total"] = tt_total

    topic_counts = Counter()
    thread_ids = set()

    for item in tt:
        if not isinstance(item, dict):
            continue
        topic = normalize_topic(item.get("topic"))
        topic_counts[topic] += 1
        tid = item.get("thread_id")
        if tid is not None:
            thread_ids.add(tid)

    row["p4_tt_thread_count"] = len(thread_ids)
    for t in sorted(TOPIC_CANONICAL):
        row[f"p4_tt_{t}_pct"] = pct(topic_counts.get(t, 0), tt_total)
        row[f"p4_tt_{t}_n"] = topic_counts.get(t, 0)

    # ── Demand-Withdraw ─────────────────────────────────────────────
    dw = p4.get("demand_withdraw", [])
    if not isinstance(dw, list):
        dw = []

    dw_events = []
    for item in dw:
        if not isinstance(item, dict):
            continue
        pat = normalize_dw_pattern(item.get("pattern"))
        cpat = normalize_dw_pattern(item.get("counter_pattern"))
        if pat is None and cpat is None:
            continue
        dw_events.append({
            "pattern": pat,
            "counter_pattern": cpat,
            "stimulus_speaker": (item.get("stimulus_speaker") or "").lower(),
            "response_speaker": (item.get("response_speaker") or "").lower(),
        })

    dw_total = len(dw_events)
    row["p4_dw_total"] = dw_total

    pat_counts = Counter()
    cpat_counts = Counter()
    party_a_pat = Counter()
    party_b_pat = Counter()

    for ev in dw_events:
        if ev["pattern"]:
            pat_counts[ev["pattern"]] += 1
            if ev["stimulus_speaker"] == "party_a":
                party_a_pat[ev["pattern"]] += 1
            elif ev["stimulus_speaker"] == "party_b":
                party_b_pat[ev["pattern"]] += 1
        if ev["counter_pattern"]:
            cpat_counts[ev["counter_pattern"]] += 1

    for p in sorted(DW_PATTERN_CANONICAL):
        row[f"p4_dw_pat_{p}"] = pat_counts.get(p, 0)
        row[f"p4_dw_cpat_{p}"] = cpat_counts.get(p, 0)

    row["p4_party_a_dw_pursue"] = party_a_pat.get("pursue", 0)
    row["p4_party_a_dw_demand"] = party_a_pat.get("demand", 0)
    row["p4_party_b_dw_pursue"] = party_b_pat.get("pursue", 0)
    row["p4_party_b_dw_demand"] = party_b_pat.get("demand", 0)

    # ── Four Horsemen ───────────────────────────────────────────────
    fh = p4.get("four_horsemen", [])
    if not isinstance(fh, list):
        fh = []

    fh_total = len(fh)
    row["p4_fh_total"] = fh_total

    fh_counts = Counter()
    party_a_fh = 0
    party_b_fh = 0

    for item in fh:
        if not isinstance(item, dict):
            continue
        marker = normalize_fh_marker(item.get("marker"))
        if marker:
            fh_counts[marker] += 1
        speaker = (item.get("speaker") or "").lower()
        if speaker == "party_a":
            party_a_fh += 1
        elif speaker == "party_b":
            party_b_fh += 1

    for m in ["criticism", "contempt", "defensiveness", "stonewalling"]:
        row[f"p4_fh_{m}"] = fh_counts.get(m, 0)

    row["p4_party_a_fh_total"] = party_a_fh
    row["p4_party_b_fh_total"] = party_b_fh

    # ── Metacommunication ───────────────────────────────────────────
    meta = p4.get("metacommunication", [])
    if not isinstance(meta, list):
        meta = []

    meta_total = len(meta)
    row["p4_meta_total"] = meta_total

    meta_counts = Counter()
    party_a_meta = 0
    party_b_meta = 0

    for item in meta:
        if not isinstance(item, dict):
            continue
        mt = normalize_meta_type(item.get("meta_type"))
        if mt:
            meta_counts[mt] += 1
        speaker = (item.get("speaker") or "").lower()
        if speaker == "party_a":
            party_a_meta += 1
        elif speaker == "party_b":
            party_b_meta += 1

    for mt in sorted(META_TYPE_CANONICAL):
        row[f"p4_meta_{mt}"] = meta_counts.get(mt, 0)

    row["p4_party_a_meta_total"] = party_a_meta
    row["p4_party_b_meta_total"] = party_b_meta

    return row


# ── Rolling Bid-Response Trajectories ───────────────────────────────────

def build_bid_trajectories(rows):
    """Build rolling 30-day bid-response ratio trajectories per partner."""
    output = []
    window = 30

    for i, r in enumerate(rows):
        start = max(0, i - window + 1)
        window_rows = rows[start:i + 1]

        # Overall
        total_bids = sum(w["p4_bid_total"] for w in window_rows)
        total_toward = sum(w["p4_bid_turn_toward"] for w in window_rows)
        total_away = sum(w["p4_bid_turn_away"] for w in window_rows)
        total_against = sum(w["p4_bid_turn_against"] for w in window_rows)

        # Per-partner bids
        party_a_bids = sum(w["p4_party_a_bid_count"] for w in window_rows)
        party_b_bids = sum(w["p4_party_b_bid_count"] for w in window_rows)

        # Per-partner valence
        party_a_vals = [w["p4_party_a_eg_valence_mean"] for w in window_rows
                        if w.get("p4_party_a_eg_valence_mean") is not None]
        party_b_vals = [w["p4_party_b_eg_valence_mean"] for w in window_rows
                        if w.get("p4_party_b_eg_valence_mean") is not None]

        output.append({
            "date": r["date"],
            "window_days": len(window_rows),
            "total_bids": total_bids,
            "turn_toward_pct": pct(total_toward, total_bids),
            "turn_away_pct": pct(total_away, total_bids),
            "turn_against_pct": pct(total_against, total_bids),
            "party_a_bids": party_a_bids,
            "party_b_bids": party_b_bids,
            "party_a_valence_30d": round(statistics.mean(party_a_vals), 3) if party_a_vals else None,
            "party_b_valence_30d": round(statistics.mean(party_b_vals), 3) if party_b_vals else None,
        })

    return output


# ── Topic Timelines ─────────────────────────────────────────────────────

def build_topic_timelines(rows):
    """Build per-month topic prevalence percentages."""
    from collections import defaultdict

    month_topics = defaultdict(Counter)
    month_totals = defaultdict(int)

    for r in rows:
        month = r["date"][:7]  # YYYY-MM
        for t in sorted(TOPIC_CANONICAL):
            n = r.get(f"p4_tt_{t}_n", 0)
            month_topics[month][t] += n
            month_totals[month] += n

    output = []
    for month in sorted(month_topics.keys()):
        total = month_totals[month]
        row = {"month": month, "total_labels": total}
        for t in sorted(TOPIC_CANONICAL):
            row[f"{t}_pct"] = pct(month_topics[month].get(t, 0), total)
            row[f"{t}_n"] = month_topics[month].get(t, 0)
        output.append(row)

    return output


# ── Four Horsemen Event Log ─────────────────────────────────────────────

def build_horsemen_events(all_p4_data):
    """Collect every Four Horsemen instance with date/context."""
    events = []
    for date_str, p4 in all_p4_data:
        fh = p4.get("four_horsemen", [])
        if not isinstance(fh, list):
            continue
        for item in fh:
            if not isinstance(item, dict):
                continue
            events.append({
                "date": date_str,
                "msg_index": item.get("msg_index"),
                "speaker": (item.get("speaker") or "").lower(),
                "marker": normalize_fh_marker(item.get("marker")),
                "evidence_quote": item.get("evidence_quote", ""),
                "model": p4.get("model", "unknown"),
            })
    return events


# ── Attachment Activation Event Log ─────────────────────────────────────

def build_attachment_events(all_p4_data):
    """Collect all attachment activation events with temporal distribution."""
    events = []
    for date_str, p4 in all_p4_data:
        aa = p4.get("attachment_activation", [])
        if not isinstance(aa, list):
            continue
        for item in aa:
            if not isinstance(item, dict):
                continue
            state = normalize_aa_state(item.get("state"))
            if state == "not_activated":
                continue
            events.append({
                "date": date_str,
                "msg_index": item.get("msg_index"),
                "speaker": (item.get("speaker") or "").lower(),
                "state": state,
                "indicators": item.get("indicators", []),
                "model": p4.get("model", "unknown"),
            })
    return events


# ── Main ────────────────────────────────────────────────────────────────

def main():
    print("=" * 70)
    print("Pass 4 -- Extraction Pipeline")
    print(f"Started: {datetime.now().isoformat()}")
    print("=" * 70)

    # Phase 1: Load all Pass 4 data
    print("\n[1/6] Loading Pass 4 data from events.json files...", flush=True)
    all_p4 = []   # list of (date_str, p4_dict)
    rows = []     # flat metric rows
    skipped = 0
    norm_count = 0

    for d in sorted(ORGANIZED.iterdir()):
        if not d.is_dir() or d.name.startswith("_") or len(d.name) != 10:
            continue
        ef = d / "events.json"
        if not ef.exists():
            continue
        try:
            ev = json.loads(ef.read_text(encoding="utf-8"))
        except Exception:
            skipped += 1
            continue

        p4 = ev.get("pass4")
        if not p4:
            skipped += 1
            continue

        all_p4.append((d.name, p4))
        try:
            row = extract_daily(p4, d.name)
            rows.append(row)
        except Exception as e:
            print(f"  WARN: {d.name} extraction error: {e}")
            skipped += 1

    print(f"  Loaded {len(rows)} dates ({skipped} skipped)")

    # Phase 2: Write daily metrics CSV
    print("\n[2/6] Writing pass4_daily_metrics.csv...", flush=True)
    if rows:
        csv_path = OUT_DIR / "pass4_daily_metrics.csv"
        fieldnames = list(rows[0].keys())
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
        print(f"  {csv_path} — {len(rows)} rows × {len(fieldnames)} columns")

    # Phase 3: Bid-response trajectories
    print("\n[3/6] Building bid-response trajectories...", flush=True)
    trajectories = build_bid_trajectories(rows)
    traj_path = OUT_DIR / "pass4_bid_response_trajectories.csv"
    if trajectories:
        fieldnames_t = list(trajectories[0].keys())
        with open(traj_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames_t)
            writer.writeheader()
            writer.writerows(trajectories)
        print(f"  {traj_path} — {len(trajectories)} rows")

    # Phase 4: Topic timelines
    print("\n[4/6] Building topic timelines...", flush=True)
    timelines = build_topic_timelines(rows)
    tl_path = OUT_DIR / "pass4_topic_timelines.csv"
    if timelines:
        fieldnames_tl = list(timelines[0].keys())
        with open(tl_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames_tl)
            writer.writeheader()
            writer.writerows(timelines)
        print(f"  {tl_path} — {len(timelines)} rows × {len(fieldnames_tl)} columns")

    # Phase 5: Four Horsemen event log
    print("\n[5/6] Building Four Horsemen event log...", flush=True)
    fh_events = build_horsemen_events(all_p4)
    fh_path = OUT_DIR / "pass4_horsemen_events.json"
    with open(fh_path, "w", encoding="utf-8") as f:
        json.dump(fh_events, f, indent=1)
    print(f"  {fh_path} — {len(fh_events)} events")

    # Phase 6: Attachment activation event log
    print("\n[6/6] Building attachment activation event log...", flush=True)
    aa_events = build_attachment_events(all_p4)
    aa_path = OUT_DIR / "pass4_attachment_events.json"
    with open(aa_path, "w", encoding="utf-8") as f:
        json.dump(aa_events, f, indent=1)
    print(f"  {aa_path} — {len(aa_events)} events")

    # Summary
    print("\n" + "=" * 70)
    print("EXTRACTION COMPLETE")
    print("=" * 70)
    print(f"  Dates processed:        {len(rows)}")
    print(f"  Daily metrics columns:  {len(fieldnames) if rows else 0}")
    print(f"  Trajectory rows:        {len(trajectories)}")
    print(f"  Topic timeline months:  {len(timelines)}")
    print(f"  Four Horsemen events:   {len(fh_events)}")
    print(f"  Attachment events:      {len(aa_events)}")
    print(f"  Output directory:       {OUT_DIR.resolve()}")

    # Quick sanity stats
    if rows:
        print("\n--- QUICK SANITY CHECK ---")
        total_bids = sum(r["p4_bid_total"] for r in rows)
        total_toward = sum(r["p4_bid_turn_toward"] for r in rows)
        print(f"  Total bids:             {total_bids}")
        print(f"  Turn-toward rate:       {pct(total_toward, total_bids)}%")

        all_val = [r["p4_eg_valence_mean"] for r in rows if r.get("p4_eg_valence_mean") is not None]
        if all_val:
            print(f"  Granular valence mean:  {statistics.mean(all_val):.3f} (11-pt scale)")

        total_fh = sum(r["p4_fh_total"] for r in rows)
        total_aa = sum(r["p4_aa_total"] for r in rows)
        total_dw = sum(r["p4_dw_total"] for r in rows)
        total_meta = sum(r["p4_meta_total"] for r in rows)
        print(f"  Four Horsemen events:   {total_fh}")
        print(f"  Attachment activations:  {total_aa}")
        print(f"  Demand-withdraw events:  {total_dw}")
        print(f"  Metacommunication:       {total_meta}")

        # Taxonomy normalization audit
        topic_total = sum(r["p4_tt_total"] for r in rows)
        print(f"\n  Topic labels processed:  {topic_total} (all normalized to 11 categories)")

    print(f"\nFinished: {datetime.now().isoformat()}")


if __name__ == "__main__":
    main()
