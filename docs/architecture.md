# ThreadTrace — Architecture

## Overview

ThreadTrace is a four-stage pipeline. Stages are **filesystem-coupled** — each
reads and writes JSON on disk rather than importing the others — so any stage
can run, re-run, or be replaced independently. Everything is config-driven.

```
ingest  ->  enrich  ->  extract  ->  report
                |
            quality (validation, runs alongside)
```

## Data layout

The corpus is a date-keyed store under `corpus/organized/`:

```
corpus/organized/<YYYY-MM-DD>/
    messages.json    # normalized messages for that date  (ingest output)
    events.json      # enrichment output                  (enrich output)
```

**`messages.json`** — a list of messages (or `{"messages": [...]}`). Each
message carries a `body`, a `direction` (`"to"` = Party B / primary,
`"from"` = Party A / counterparty), a timestamp, and a `type`.

**`events.json`** — accumulates enrichment under stable keys:
`pass1`, `pass2`, `pass3`, `pass4` (one per enrichment pass), plus
`llm_constructs` (pre-pass constructs) and per-pass metadata. Per-party data
inside these objects is keyed `party_a` / `party_b` — never real names.

## The stages

### 1. Ingest — `pipeline/ingest/`

Normalizes raw message exports into the date-keyed corpus.

- `ingest_generic.py` — generic CSV / TXT / PDF adapter. **This is the front
  door — most adopters need only this file.**
- `step1`–`step9`, `organize_timeline.py`, `generate_content_md.py` —
  **optional.** A worked example of a custom adapter for structured SMS-style
  exports, kept as a reference for fork-buyers writing their own adapter. If
  you only ingest CSV/TXT/PDF you can ignore these entirely.

### 2. Enrich — `pipeline/enrich/` + `pipeline/run_pipeline.py`

Four LLM passes label each date. Each pass sends a date's messages to an LLM
with a behavioral-coding prompt and writes the result to `events.json[passN]`.

| Pass | File | Rubrics |
|---|---|---|
| 1 — mechanical | `pass1_mechanical.py` | speech acts, Gricean compliance, topic selectivity, adjacency pairs, defense mechanisms, linguistic features |
| 2 — interpretive | `pass2_interpretive.py` | SASB position, polyvagal state, cognitive patterns, CBCA markers, defense cascade, discourse markers, complementarity |
| 3 — dynamics | `pass3_dynamics.py` | per-message valence, repair sequences, escalation chains, topic initiative, session boundaries |
| 4 — relational | `pass4_relational.py` | bid/response, emotion (valence-arousal-dominance), attachment activation, topic threads, demand-withdraw, four horsemen, metacommunication |

`run_pipeline.py` is the **atomic runner** — it issues one focused LLM call per
(date, dimension) pair across all four passes, which is more reliable than
asking for a whole pass at once. `pipeline/reenrich/` re-runs passes with
higher-quality cloud models.

Passes are **idempotent**: on start they scan `events.json` files and process
only dates not yet enriched. Safe to re-run.

### 3. Extract — `pipeline/extract/`

Derives analysis products from the enrichment: `extract_metrics.py` (per-date
metrics), `extract_pass4.py`, `extract_repair_events.py`, `visualize.py`
(charts), `embed_voyage.py` (semantic embeddings).

> `embed_voyage.py` is **optional** and requires a paid Voyage AI API key.
> The pipeline — ingest, enrich, extract metrics, and report — runs fully
> without it; semantic embeddings are an add-on, not a dependency.

### 4. Report — `pipeline/report/`

Assembles the analytical report from the enriched corpus — timeline, issue
summary, and sentiment chart in the minimal v0.1; see
[product-theory.md](product-theory.md) for the full six-part roadmap.

### Quality — `pipeline/quality/`

`schema_validator.py` checks `events.json` against schema contracts;
`schema_data_fixer.py` normalizes common LLM output drift; `audit_quality.py`
reports corpus coverage and quality.

## Party model

Exactly two parties, by role:

- **`party_a`** — the counterparty (inbound, `direction: "from"`)
- **`party_b`** — the primary side / corpus owner (outbound, `direction: "to"`)

These literal keys appear in all enrichment data. Human-readable display names
come from config and are used only in prompts and reports.

## Configuration

`config/analysis-config.json` (per-matter, gitignored) — falls back to
`analysis-config.example.json`. `pipeline/_config.py` is the single loader;
every stage imports it. It exposes: `corpus_root()`, `party_name()`,
`relationship_context()`, `analysis_goals()`, `llm_endpoints()`,
`llm_backend()`, `llm_api_key()`.

## LLM backends

The `llm.backend` config value selects `local`, `cloud`, or `stub`. Endpoints
(URL, model, workers) are listed in config. API keys are read from the
environment variable named by `llm.api_key_env` — never from files in the repo.

**What the runner actually speaks today.** `run_pipeline.py`'s enrichment call
targets the **Ollama `/api/chat` API** — i.e. a local, Ollama-compatible
endpoint. The `cloud` backend value is accepted, but there is no native
OpenAI-style cloud client in v0.1. To run enrichment against a cloud model,
either:

- put an **OpenAI-compatible proxy** in front of the cloud model that exposes
  the Ollama `/api/chat` API, or
- write a small adapter for your cloud provider's API.

A native OpenAI-compatible cloud adapter is on the **v1.5 roadmap**.

The `stub` backend needs no endpoint at all — it runs offline with heuristic
coding (see `pipeline/enrich/stub_enrich.py`); it is for demos and tests and is
explicitly not analysis-grade.

Cloud-quality models are recommended for the enrichment layer; smaller local
models produce systematically weaker behavioral coding.
