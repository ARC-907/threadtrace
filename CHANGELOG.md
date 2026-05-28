# Changelog

All notable changes to ThreadTrace are recorded here.

## v1.0.0 — 2026 — First public release (pre-release)

First public release of ThreadTrace as a free, open-source **developer
template**. The pipeline is the same one validated at v0.1; this release makes
it publishable and adds the buyer-facing layer.

**Licensing**
- Relicensed under **Apache-2.0** (`LICENSE`) — replaces the prior proprietary
  notice. Added a `NOTICE` file covering attribution and dependency licenses.
- The ThreadTrace Pro bundle (sold separately) is under its own commercial
  license; the free pipeline is and remains fully functional on its own.

**Trust and attribution**
- Added `reference/SOURCES.md` — credits every academic framework the
  enrichment rubrics draw on (Gottman, Cialdini, SASB/Benjamin,
  polyvagal/Porges, CBCA/Steller & Köhnken, Vaillant, and others) with primary
  authors and citations.
- Added `SECURITY.md` — vulnerability reporting and data-handling notes.
- Added a standing scope-and-use disclaimer block (header + footer) to the
  **generated report itself**: decision support, not a diagnosis, not proof,
  and a reminder to confirm the right to analyze the correspondence.
- Added `CONTRIBUTING.md` and GitHub issue templates.

**Documentation**
- README rewritten to lead with the developer/analyst buyer and the
  fork-and-specialize promise; the report roadmap (parts 4–6) is framed
  explicitly as roadmap.
- `docs/product-theory.md` reframed as buyer-facing design notes.
- Corrected the LLM-backend documentation: the enrichment runner speaks the
  **local Ollama `/api/chat` API**; a native cloud adapter is v1.5 roadmap.
  Prior docs overstated this as "cloud or local."
- Stated the tested Python range (3.10–3.14) and the matplotlib/3.14 note in
  `requirements.txt` and the README.
- Documented `step1`–`step9` and `embed_voyage.py` as optional components.

**Examples**
- Committed a rendered sample report under `examples/sample-report/` —
  `report.md` plus the sentiment chart — so the deliverable is visible without
  running the pipeline.

**Hygiene**
- `config/analysis-config.json` (per-matter, may name real parties) is now
  gitignored, matching what the docs always said.
- Removed Research-Library kit scaffolding from `reference/`; added
  `reference/README.md` explaining the folder.

## v0.1 — 2026-05-21 — Initial productization

First ThreadTrace build. Productized from an internal behavioral-analysis
pipeline into a generic, decontaminated Correspondence Intelligence System.

**Pipeline engine**
- Four-stage pipeline: ingest -> enrich (4 LLM passes) -> extract -> report
- Config-driven party identity, corpus paths, and LLM endpoints (`config/`)
- Enrichment runs against a local Ollama-compatible endpoint, or fully offline
  via the heuristic `stub` backend; no model training required
- Generic CSV / TXT / PDF ingest adapter
- Minimal report generator (timeline + issue summary + sentiment chart)
- Synthetic sample corpus and end-to-end smoke test in `examples/`

**Decontamination**
- Removed all source-specific identity, infrastructure, and credentials
- Removed the model-training, simulator, policy, and inference-harness layers
  (out of scope for the MVP)
- Party identity parameterized to `party_a` / `party_b` throughout

**Documentation**
- Product theory, architecture, and extension guide under `docs/`

This was a fresh repository with no inherited history.
