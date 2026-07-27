# Extending ThreadTrace for a new use case

ThreadTrace ships configured for generic two-party correspondence analysis,
and the default configuration works for most uses without changes. This
document is for when you *do* want to specialize — narrowing the analysis to a
specific domain (a contractor dispute, a vendor relationship, a sales review,
an internal-team review, or anything else with two parties exchanging messages
over time). Adaptation is configuration plus, where needed, schema changes. No
model training is involved.

If you are not sure whether you need to adapt, run the default config first —
the generic settings are usable on their own.

## Step 1 — Define the interpretive lens

Edit `config/analysis-config.json`:

- **Parties.** Set `display_name` and `channel_ids` for `party_a` (the
  counterparty) and `party_b` (the primary side). The roles are fixed;
  the names and channels are yours.
- **Relationship context.** Set `relationship_context` to a short, neutral
  description (e.g. `"a client and a service vendor under an active contract"`).
  This string is injected into every enrichment prompt — it frames the
  analysis without naming anyone.
- **Goals.** Set `analysis_goals` to outcomes that matter for the use case
  (e.g. `["clarify_scope", "surface_disagreement", "repair_trust",
  "de_escalate"]`).

## Step 2 — Review the enrichment schema

The four passes (`pipeline/enrich/`) code ~25 rubrics drawn from established
behavioral-science frameworks (credited in `reference/SOURCES.md`). Most
transfer across domains; some may not fit.

- **Pass 1 (mechanical)** — speech acts, Gricean maxims, adjacency pairs:
  generic, transfer cleanly.
- **Pass 2 (interpretive)** — SASB and discourse markers are generic; review
  the polyvagal and defense-cascade rubrics for use-case fit.
- **Pass 3 (dynamics)** — valence, escalation, repair, topic initiative:
  generic.
- **Pass 4 (relational)** — bid/response, demand-withdraw, topic threads, and
  the four-horsemen conflict markers transfer well to business correspondence.
  **attachment_activation** is available but **off by default** in
  `pipeline/enrich/pass4_relational.py`'s `ALL_RUBRICS` list — it is calibrated
  for relational/clinical analysis and is not appropriate for transactional
  business correspondence. Add it back to `ALL_RUBRICS` if your use case (e.g.
  dyadic/attachment research) needs it.

To change a rubric, edit the `build_system_prompt()` body in the relevant pass
and update `pipeline/quality/schema_validator.py` to match. Keep the
`events.json` key (`pass1`..`pass4`) and the `party_a`/`party_b` convention.

## Step 3 — Ingest a corpus

The pipeline expects messages organized by date under
`corpus/organized/<YYYY-MM-DD>/messages.json` (schema in
[architecture.md](architecture.md)).

- For CSV / TXT / PDF exports, use `pipeline/ingest/ingest_generic.py`.
- For another format, write a small adapter that emits the same
  `messages.json` schema. The `step1`–`step9` scripts are a worked example.

## Step 4 — Run

```bash
python pipeline/run_pipeline.py        # enrichment, all four passes
python pipeline/extract/extract_metrics.py
python pipeline/report/build_report.py
```

Cloud-quality models are strongly recommended for the enrichment layer.

## Step 5 — Validate

```bash
python pipeline/quality/schema_validator.py
python pipeline/quality/audit_quality.py
```

Both report coverage and any schema violations. Re-run enrichment on flagged
dates — the passes are idempotent.

---

The two productization paths (turnkey product vs. fork-and-specialize template)
are discussed in [product-theory.md](product-theory.md).
