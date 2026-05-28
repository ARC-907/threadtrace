# -*- coding: utf-8 -*-
"""Ingest stage — Step 8: Regenerate content.md with all enrichment layers.

Regenerates content.md in each date folder, combining:
- Original: Summary, Messages, Transcripts, Observer Log
- Enrichment: Structured Events, Threads, Temporal Windows, Psychological
  Annotations, Latency Metrics, LLM Behavioral Constructs

Run this AFTER Step 7 (LLM scoring) completes.

Party keys consumed from events.json: party_a = counterparty (inbound,
direction 'from'); party_b = primary side (outbound, direction 'to').

Usage:
    python step8_regenerate_content_md.py [--transcripts-dir DIR]
                                          [--corpus-dir DIR]

Defaults:
    --corpus-dir       = corpus_root() from config
    --transcripts-dir  = <raw inputs>/Transcripts
"""
import argparse
import json
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root, party_name


def main():
    parser = argparse.ArgumentParser(
        description="Regenerate content.md in each date folder with all "
                    "enrichment layers."
    )
    parser.add_argument(
        "--corpus-dir",
        type=Path,
        default=None,
        help="Organized corpus directory (date folders). Defaults to corpus_root().",
    )
    parser.add_argument(
        "--transcripts-dir",
        type=Path,
        default=None,
        help="Directory of call transcript .txt files. "
             "Defaults to <raw inputs>/Transcripts.",
    )
    args = parser.parse_args()

    output = (args.corpus_dir or corpus_root()).resolve()
    transcripts_dir = (
        args.transcripts_dir or (corpus_root().parent / "raw" / "Transcripts")
    ).resolve()

    primary = party_name("primary")
    counterparty = party_name("counterparty")

    # Pre-load transcript file contents
    transcript_content = {}
    if transcripts_dir.exists():
        for tf in transcripts_dir.iterdir():
            if tf.suffix == ".txt":
                transcript_content[tf.name] = tf.read_text(encoding="utf-8")

    # Load transcript index
    ti_path = output / "transcript_index.json"
    date_transcripts = {}
    if ti_path.exists():
        ti = json.load(open(ti_path, encoding="utf-8"))
        for t in ti.get("transcripts", []):
            for d in t.get("matched_dates", []):
                date_transcripts.setdefault(d, []).append(t["filename"])

    written = 0
    skipped = 0

    for d in sorted(output.iterdir()):
        if not d.is_dir() or not re.match(r"\d{4}-\d{2}-\d{2}$", d.name):
            continue

        date = d.name
        dow = datetime.strptime(date, "%Y-%m-%d").strftime("%A")
        ep = d / "events.json"
        mp = d / "messages.json"

        sections = []
        ev = {}

        # Load events.json once
        if ep.exists():
            ev = json.load(open(ep, encoding="utf-8"))

        # === HEADER ===
        sections.append(f"# {date} ({dow})\n")

        # Temporal windows badge
        tw = ev.get("temporal_windows", [])
        if tw:
            badges = []
            for w in tw:
                if w["type"] == "WORK_SHIFT":
                    badges.append(f"🏥 {w['label']}")
                elif w["type"] == "PHYSIOLOGICAL_ANCHOR":
                    phase = w.get("phase_on_date", "inter-phase")
                    badges.append(f"🔄 {phase}")
            if badges:
                sections.append(f"*Windows: {' | '.join(badges)}*\n")

        # === SUMMARY ===
        topics = ev.get("topics", [])
        summary = ev.get("daily_summary", "")
        if topics or summary:
            sections.append("## Summary\n")
            if topics:
                sections.append(f"**Topics:** {', '.join(topics)}\n")
            if summary:
                sections.append(f"{summary}\n")

        # === LLM BEHAVIORAL CONSTRUCTS ===
        llm = ev.get("llm_constructs", {})
        if llm and "party_b" in llm and llm.get("status") != "skipped":
            sections.append("## Behavioral Analysis\n")

            # Day summary
            ds = llm.get("day_summary", "")
            if ds:
                sections.append(f"*{ds}*\n")

            # Overall metrics
            warmth = llm.get("warmth_level", "?")
            conflict = llm.get("conflict_intensity", "?")
            gottman = llm.get("gottman_indicators", [])
            sections.append(f"**Warmth:** {warmth}/5 | **Conflict:** {conflict}/5\n")
            if gottman:
                sections.append(f"**Gottman Indicators:** {', '.join(gottman)}\n")

            # Per-party constructs
            for person, label in [("party_b", primary), ("party_a", counterparty)]:
                pd = llm.get(person, {})
                if not pd:
                    continue

                sections.append(f"\n### {label}\n")

                # 5 core constructs
                constructs = []
                for c in ["validation", "autonomy_support", "pursuit_restraint",
                           "privacy_respect", "collaborative_problem_solving"]:
                    val = pd.get(c, {})
                    if isinstance(val, dict):
                        score = val.get("score", "?")
                        evidence = val.get("evidence", "")
                        line = f"- **{c.replace('_',' ').title()}:** {score}/5"
                        if evidence:
                            line += f" — *\"{evidence}\"*"
                        constructs.append(line)
                    elif isinstance(val, (int, float)):
                        constructs.append(f"- **{c.replace('_',' ').title()}:** {val}/5")

                if constructs:
                    sections.append("\n".join(constructs) + "\n")

                # Categorical assessments
                cats = []
                for cat in ["attachment_signal", "communication_style",
                            "emotional_regulation", "relational_posture"]:
                    v = pd.get(cat, "")
                    if v:
                        cats.append(f"**{cat.replace('_',' ').title()}:** {v}")
                if cats:
                    sections.append(" | ".join(cats) + "\n")

        # === LATENCY METRICS ===
        lm = ev.get("latency_metrics", {})
        if lm and lm.get("response_pairs", 0) > 0:
            sections.append("## Response Latency\n")
            sections.append(f"**Initiator:** {lm.get('initiator', '?')} | **Response Pairs:** {lm['response_pairs']}\n")

            for label, key in [(primary, "party_b_response_stats"),
                               (counterparty, "party_a_response_stats")]:
                stats = lm.get(key)
                if stats:
                    sections.append(f"- **{label}:** mean={stats['mean_minutes']:.1f}min, median={stats['median_minutes']:.1f}min, range={stats['min_minutes']:.1f}-{stats['max_minutes']:.1f}min ({stats['count']} responses)")

            bands = lm.get("band_distribution", {})
            if bands:
                band_str = ", ".join(f"{k}: {v}" for k, v in sorted(bands.items()))
                sections.append(f"- **Bands:** {band_str}")

            sections.append("")

        # === MESSAGES ===
        if mp.exists():
            msgs = json.load(open(mp, encoding="utf-8"))
            all_msgs = msgs.get("messages", []) if isinstance(msgs, dict) else msgs
            if all_msgs:
                sections.append(f"## Messages ({len(all_msgs)})\n")
                for m in all_msgs:
                    time_str = m.get("time", "")
                    direction = m.get("direction", "")
                    body = m.get("body", "")
                    if direction == "to":
                        arrow = f"→ To {counterparty}"
                    elif direction == "from":
                        arrow = f"← From {counterparty}"
                    else:
                        arrow = direction
                    sections.append(f"**{time_str}** {arrow}  ")
                    sections.append(f"{body}\n")

        # === STRUCTURED EVENTS ===
        sym_events = ev.get("sym_events", [])
        if sym_events:
            sections.append(f"## Structured Events ({len(sym_events)})\n")
            for se in sym_events:
                eid = se.get("event_id", "?")
                etype = se.get("event_type", "?")
                subtype = se.get("subtype", "")
                summary_text = se.get("content_summary", "")
                conf = se.get("confidence", 0)
                thread = se.get("thread_id", "")
                tone = se.get("features", {}).get("tone", "")

                type_label = f"{etype}/{subtype}" if subtype else etype
                sections.append(f"### [{eid}] {type_label} (confidence: {conf})\n")
                sections.append(f"{summary_text}\n")

                # Feature details
                features = se.get("features", {})
                detail_parts = []
                if tone:
                    detail_parts.append(f"tone: {tone}")
                if thread:
                    detail_parts.append(f"thread: {thread}")
                fr = features.get("followup_required", {})
                if isinstance(fr, dict) and fr.get("value"):
                    detail_parts.append(f"followup: {fr.get('reason','yes')}")
                if detail_parts:
                    sections.append(f"*{' | '.join(detail_parts)}*\n")

                # Markers
                markers = se.get("markers", {})
                if markers:
                    marker_strs = []
                    for mk, mv in markers.items():
                        if isinstance(mv, dict):
                            marker_strs.append(f"{mk}: {mv.get('value', '?')}")
                        else:
                            marker_strs.append(f"{mk}: {mv}")
                    sections.append(f"Markers: {', '.join(marker_strs)}\n")

                # Annotator note
                note = se.get("annotator_note", "")
                if note:
                    sections.append(f"> *{note}*\n")

        # === THREADS ===
        sym_threads = ev.get("sym_threads", [])
        if sym_threads:
            sections.append(f"## Active Threads ({len(sym_threads)})\n")
            for st in sym_threads:
                tid = st.get("thread_id", "?")
                topic = st.get("topic", "?")
                status = st.get("status", "?")
                spans = st.get("spans_dates", [])
                local_events = st.get("events_on_this_date", [])

                sections.append(f"- **{tid}** — {topic} ({status})")
                if len(spans) > 1:
                    sections.append(f"  Spans: {', '.join(spans)}")
                sections.append(f"  Events here: {', '.join(local_events)}")
                note = st.get("annotator_note", "")
                if note:
                    sections.append(f"  > *{note}*")
                sections.append("")

        # === PSYCHOLOGICAL ANNOTATIONS ===
        psy = ev.get("psy_annotations", [])
        if psy:
            sections.append(f"## Psychological Annotations ({len(psy)})\n")
            for pa in psy:
                eid = pa.get("event_id", "?")
                for c in pa.get("constructs", []):
                    name = c.get("name", "?")
                    score = c.get("score", "?")
                    conf = c.get("confidence", "?")
                    evidence = c.get("evidence_span", "")[:100]
                    note = c.get("annotator_note", "")
                    sections.append(f"- **{eid}** — {name}: {score}/1.0 (conf: {conf})")
                    if evidence:
                        sections.append(f"  > *\"{evidence}\"*")
                    if note:
                        sections.append(f"  {note}")
                sections.append("")

        # === PHONE RECORDINGS ===
        trans_files = date_transcripts.get(date, [])
        if trans_files:
            sections.append(f"## Phone Recordings ({len(trans_files)})\n")
            for tf_name in trans_files:
                content = transcript_content.get(tf_name, "")
                if content:
                    sections.append(f"### {tf_name}\n")
                    sections.append(f"{content}\n")

        # === OBSERVER LOG ===
        oms = ev.get("observer_matches", [])
        if oms:
            sections.append(f"## Observer Log ({len(oms)} exchanges)\n")
            for om in oms:
                oid = om.get("observer_exchange_id", "?")
                obs_text = om.get("observer_text", om.get("observer_preview", ""))
                ai_text = om.get("ai_response_preview", "")

                sections.append(f"### Exchange #{oid}\n")
                sections.append("**Observer:**\n")
                sections.append(f"> {obs_text}\n")
                if ai_text:
                    sections.append("**AI Assistant:**\n")
                    sections.append(f"> {ai_text}\n")

        # Write
        has_content = any(
            s.startswith("## ") for s in sections if s.startswith("## ") and s != "## Summary\n"
        )

        md_path = d / "content.md"
        md_path.write_text("\n".join(sections), encoding="utf-8")
        if has_content:
            written += 1
        else:
            skipped += 1

    print(f"Regenerated {written} content.md files ({skipped} with header/summary only).")


if __name__ == "__main__":
    main()
