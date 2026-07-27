# Copilot Instructions — ThreadTrace

## Project type

ThreadTrace is a **Correspondence Intelligence System** — a configurable
pipeline that analyzes a two-party communication history and produces a
structured three-part report (timeline / issue map / sentiment trajectory).
Shipped as a fork-and-specialize developer template. See `README.md` and
`docs/product-theory.md`.

## Architecture

A four-stage, filesystem-coupled pipeline (stages share data via JSON on disk,
not imports): `ingest -> enrich -> extract -> report`, with `quality`
validation alongside. Full detail in `docs/architecture.md`.

- `config/` — `analysis-config.json` (parties, goals, LLM endpoints)
- `pipeline/` — `ingest/`, `enrich/`, `extract/`, `quality/`, `report/`, `run_pipeline.py`
- `pipeline/_config.py` — the single config loader; every stage imports it
- `corpus/` — date-keyed message/enrichment store (content gitignored)
- `reference/` — `SOURCES.md` only: academic-framework attribution
- `examples/` — fictional sample corpus + end-to-end smoke test

## Running

```bash
cp config/analysis-config.example.json config/analysis-config.json   # then edit
export THREADTRACE_LLM_KEY=...            # or set llm.backend to local / stub
python pipeline/ingest/ingest_generic.py <export-file>
python pipeline/run_pipeline.py
python pipeline/report/build_report.py
```

Core pipeline is Python standard library only (tested 3.10–3.14). Extraction /
reporting / tests need `requirements.txt`.

The enrichment runner (`run_pipeline.py`) speaks the **local Ollama `/api/chat`
API**. The `stub` backend runs offline with no endpoint. A native cloud adapter
is v1.5 roadmap — for now, cloud means an OpenAI-compatible proxy fronting the
Ollama API. Do not describe ThreadTrace as having a native cloud LLM client.

## Conventions

- **Two parties, by role:** `party_a` (counterparty, inbound `direction:"from"`)
  and `party_b` (primary, outbound `direction:"to"`). These literal keys appear
  in all enrichment data — never real names.
- **Enrichment keys** in `events.json`: `pass1`..`pass4`, plus
  `llm_constructs`. Backup keys: `passN_local_original` — never modify.
- **All identity, paths, endpoints, and keys come from config** via
  `pipeline/_config.py`. Do not hardcode them.
- API keys are read from the environment only — never written to a file in the
  repo.
- Enrichment passes are idempotent — safe to re-run; they skip done dates.

## Decontamination discipline

This repo was productized from a contaminated template. Keep it clean:

- **Never commit** real correspondence data, real party names, phone numbers,
  email addresses, API keys, absolute machine paths, or private IP addresses.
- Real corpus data stays under `corpus/` (gitignored). Only the fictional
  `examples/` corpus is committed.
- Before publishing, scan the repo for secrets, PII, machine-specific paths,
  and private IP addresses.

## Key documents

- `docs/product-theory.md` — design notes: what ThreadTrace is for, the scope
  boundary, the report roadmap
- `docs/architecture.md` — pipeline stages, data schema, configuration, LLM
  backends
- `docs/extending.md` — adapting ThreadTrace for a new use case
- `reference/SOURCES.md` — academic-framework attribution
