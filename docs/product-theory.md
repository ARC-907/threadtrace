# ThreadTrace — Design Notes and Product Rationale

> **What this document is.** Design notes — the concept behind ThreadTrace, the
> boundary it deliberately holds, and the report roadmap. It is shipped so a
> fork-buyer understands *why* the pipeline is shaped the way it is. It is not
> a marketing page and not a specification; the specification is the code and
> `docs/architecture.md`.

---

## 1. The concept

ThreadTrace is a **Correspondence Intelligence System**: hand it a two-party
message or email history and it detects timeline shifts, recurring issues,
sentiment changes, unresolved commitments, escalation points, and response
gaps, and assembles a structured report.

The core thesis: **show the state changes in a relationship over time** — not
"summarize my emails." A generic summarizer produces a recap; ThreadTrace
produces a structured analytical object.

### Naming and framing discipline

ThreadTrace uses the *business* framing, not a *therapeutic* one — by design.

- The honest, respectable framing is **decision support and chronology
  generation from correspondence**.
- ThreadTrace avoids diagnostic language. It does not "detect" personality
  disorders, and it does not claim to *prove* anything. It organizes, indexes,
  and highlights patterns; the interpretation stays with the human using it.

This discipline is not just marketing hygiene — it shapes the product. There is
deliberately no "predict the next message" or party-simulation capability,
because that is the therapeutic/forecasting framing ThreadTrace stays out of.

## 2. Who it is for

The clean wedge is **business / client / legal-adjacent communication** — not
personal relationships. ThreadTrace v0.1 ships as a runnable pipeline you
configure and execute yourself, so the direct user is anyone with the
correspondence in hand and basic command-line comfort — frequently an analyst,
consultant, or solo developer specializing it for a matter, but equally often
someone with their own business correspondence reconstructing what happened.
Downstream beneficiaries (small law firms, HR and dispute consultants, sales
and customer-success teams) consume what gets built on top of it.

The sharp underlying pain ThreadTrace addresses: *"I have 600 emails and texts.
What happened, when, who promised what, and where did the relationship break?"*

A personal-relationship use exists but is a separate, riskier market with real
privacy hazards — ThreadTrace is not aimed at it, and any such use should be
kept strictly local.

## 3. What makes it different

A generic AI summarizer gives a recap. ThreadTrace produces a **structured
analytical object** built on a behavioral-coding layer — ~31 dimensions drawn
from established behavioral-science frameworks (credited in
[`reference/SOURCES.md`](../reference/SOURCES.md)):

- a chronological timeline of state changes;
- an issue taxonomy and topic-recurrence map;
- a sentiment / escalation trajectory;
- and, on the roadmap, a commitment ledger, an escalation summary, and an
  evidence-linked packet.

This maps onto how a careful analyst already reconstructs a contested
correspondence by hand — who said what, when, what changed, what contradicted
prior statements. ThreadTrace metricizes that work and makes it repeatable.

## 4. Scope boundary

**In scope for v0.1:**

- Intake from uploaded exports — CSV, TXT, PDF.
- The four-stage pipeline: ingest → enrich → extract → report.
- The **three-part report**: timeline, issue map, sentiment trajectory.
- An offline heuristic `stub` backend so the pipeline runs with no API key.

**Deliberately deferred:**

- Direct platform integrations (Gmail, iMessage, Slack, CRM APIs) — exports
  first.
- MBOX and native chat-export parsers — after the core formats.
- Any "predict the next message" or party-simulation capability — out of
  scope on principle (see §1).
- An ingest-from-UI / hosted multi-user app — the v0.1 dashboard
  (`threadtrace-dashboard`) is a local-trust **read-only** viewer for
  generated reports. The pipeline still runs from the CLI; uploading a
  history and running the pipeline from the UI is v0.2+ work.

### The six-part report — roadmap

ThreadTrace's full target deliverable is a six-part report. **v0.1 ships three
parts; parts 4–6 are roadmap, not a missing feature.**

| Part | v0.1 status |
|---|---|
| 1. Timeline of state changes | **shipped** |
| 2. Issue map / topic taxonomy | **shipped** |
| 3. Sentiment / escalation trajectory | **shipped** |
| 4. Commitment ledger | roadmap → v1.5 |
| 5. Evidence packet | roadmap → v1.5 |
| 6. Escalation summary | roadmap → v1.5 |

The enrichment layer already produces the underlying data for parts 4–6 (bids,
commitments, escalation chains, valence, topic threads). Completing the
commitment ledger and the evidence packet is largely assembly and presentation
work against data the pipeline already emits. An "escalation summary" is
treated as the careful framing for what might otherwise be a single composite
"risk score" — a single number invites exactly the diagnostic overclaim
ThreadTrace avoids, so the roadmap favors a transparent, multi-signal summary
over one score.

## 5. Why a fork-and-specialize template

ThreadTrace v0.1 is shipped as a **developer template**, not a turnkey tool.

The pipeline's stages are filesystem-coupled — each reads and writes JSON on
disk rather than importing the others — so any stage runs, re-runs, or gets
replaced independently. That is unusual for a "product," but it is exactly what
a fork-and-specialize adopter wants: swap the ingest adapter for your export
format, edit a rubric prompt for your domain, re-run one stage without
re-running the rest. [`docs/extending.md`](extending.md) is the manual for that
work.

A turnkey "upload a history, get a report" tool is a plausible future shape.
v0.1 ships the template plus a local-trust read-only dashboard
(`threadtrace-dashboard`) for browsing generated reports — the
upload-and-run-pipeline flow that closes the turnkey loop is v0.2+. Shipping
the template + viewer is the honest current state of the asset.

## 6. Risk flags (for anyone forking or deploying ThreadTrace)

- **Privacy is paramount.** Treat all ingested content as sensitive. Corpus
  data and per-matter configs are gitignored; keys are environment-only. See
  [SECURITY.md](../SECURITY.md).
- **Consent.** A user may analyze other people's messages. Surface the
  consent responsibility wherever you deploy ThreadTrace — the generated report
  already carries a standing reminder.
- **No legal or clinical overclaim.** ThreadTrace organizes and highlights; it
  does not prove, and it does not diagnose. Keep that true in any product you
  build on it.
- **Enrichment quality tracks model quality.** The `stub` backend is heuristic
  and not analysis-grade; small local models produce systematically weaker
  coding. Cloud-quality models are recommended for real analysis.

## 7. Confidence in the design

- Coherent product concept: **high**.
- Technical alignment with the existing pipeline: **high** — the enrichment and
  extraction layers already do the hard part.
- The clean wedge: business / client / legal-adjacent correspondence analysis,
  delivered first as a developer template that an analyst forks and specializes.
