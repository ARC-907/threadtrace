# -*- coding: utf-8 -*-
"""End-to-end smoke test: ingest -> enrich (offline stub) -> report.

Runs the whole ThreadTrace pipeline against the fictional sample corpus in a
temporary directory, with no LLM. Proves the stages connect and the data
schema flows cleanly from one stage to the next.
"""
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
for _sub in ("pipeline/ingest", "pipeline/enrich", "pipeline/report"):
    _p = str(_REPO / _sub)
    if _p not in sys.path:
        sys.path.insert(0, _p)

import ingest_generic   # noqa: E402
import stub_enrich      # noqa: E402
import build_report     # noqa: E402

SAMPLE_CSV = _REPO / "examples" / "raw" / "sample-correspondence.csv"


def test_sample_csv_is_present():
    assert SAMPLE_CSV.exists(), f"missing sample corpus: {SAMPLE_CSV}"


def test_end_to_end_ingest_enrich_report(tmp_path):
    corpus = tmp_path / "organized"
    report_dir = tmp_path / "report"

    # 1. ingest the raw CSV export
    stats = ingest_generic.ingest(SAMPLE_CSV, corpus, primary="Atlas Web Services")
    assert stats["total_dates"] >= 10
    assert stats["total_messages"] >= 30
    date_dirs = sorted(d for d in corpus.iterdir() if d.is_dir())
    assert date_dirs, "ingest produced no date folders"
    assert all((d / "messages.json").exists() for d in date_dirs)

    # 2. enrich offline — no LLM, no API key
    stub_enrich.enrich_corpus(corpus)
    assert all((d / "events.json").exists() for d in date_dirs)

    # 3. build the report
    report = build_report.build_report(corpus, report_dir)
    assert report.exists()
    text = report.read_text(encoding="utf-8")
    for section in ("Timeline", "Issue", "Sentiment"):
        assert section in text, f"report missing section: {section}"
    assert (report_dir / "sentiment.png").exists()
    assert len(text) > 500, "report suspiciously short"
