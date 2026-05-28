# -*- coding: utf-8 -*-
"""Ingest stage — generate content.md in each date folder.

Writes a human-readable content.md into every date folder of the organized
corpus, combining the raw content from messages, transcripts, and observer
exchanges for that date.

Usage:
    python generate_content_md.py [--transcripts-dir DIR] [--corpus-dir DIR]

Defaults:
    --corpus-dir       = corpus_root() from config
    --transcripts-dir  = <raw inputs>/Transcripts  (corpus_root().parent/"raw")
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
        description="Generate content.md in each date folder from messages, "
                    "transcripts, and observer exchanges."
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

    counterparty = party_name("counterparty")

    # Pre-load transcript file contents by filename
    transcript_content = {}
    if transcripts_dir.exists():
        for tf in transcripts_dir.iterdir():
            if tf.suffix == ".txt":
                transcript_content[tf.name] = tf.read_text(encoding="utf-8")

    # Load transcript index for date->filename mapping
    ti_path = output / "transcript_index.json"
    date_transcripts = {}
    if ti_path.exists():
        ti = json.load(open(ti_path, encoding="utf-8"))
        # Build date -> list of transcript filenames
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

        # Header
        sections.append(f"# {date} ({dow})\n")

        # --- Events summary ---
        if ep.exists():
            ev = json.load(open(ep, encoding="utf-8"))
            topics = ev.get("topics", [])
            summary = ev.get("daily_summary", "")
            if topics or summary:
                sections.append("## Summary\n")
                if topics:
                    sections.append(f"**Topics:** {', '.join(topics)}\n")
                if summary:
                    sections.append(f"{summary}\n")

        # --- Messages ---
        if mp.exists():
            msgs = json.load(open(mp, encoding="utf-8"))
            all_msgs = msgs.get("messages", [])
            if all_msgs:
                sections.append(f"## Messages ({len(all_msgs)})\n")
                for m in all_msgs:
                    time = m.get("time", "")
                    direction = m.get("direction", "")
                    body = m.get("body", "")
                    # Arrow for direction
                    if direction == "to":
                        arrow = f"→ To {counterparty}"
                    elif direction == "from":
                        arrow = f"← From {counterparty}"
                    else:
                        arrow = direction
                    sections.append(f"**{time}** {arrow}  ")
                    sections.append(f"{body}\n")

        # --- Transcripts ---
        trans_files = date_transcripts.get(date, [])
        if trans_files:
            sections.append(f"## Phone Recordings ({len(trans_files)})\n")
            for tf_name in trans_files:
                content = transcript_content.get(tf_name, "")
                if content:
                    sections.append(f"### {tf_name}\n")
                    sections.append(f"{content}\n")

        # --- Observer exchanges ---
        if ep.exists():
            ev = json.load(open(ep, encoding="utf-8"))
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

        # Only write if there's actual content beyond the header + summary
        has_content = any(
            "## Messages" in s or "## Phone" in s or "## Observer" in s
            for s in sections
        )

        if has_content:
            md_path = d / "content.md"
            md_path.write_text("\n".join(sections), encoding="utf-8")
            written += 1
        else:
            skipped += 1

    print(f"Done. Wrote {written} content.md files, skipped {skipped} (no content).")


if __name__ == "__main__":
    main()
