# Security Policy

ThreadTrace ingests correspondence, which is frequently sensitive. This file
states how to report a vulnerability and how ThreadTrace handles data.

## Reporting a vulnerability

If you find a security vulnerability in ThreadTrace, please report it
**privately** — do not open a public issue for it.

- Use GitHub's **private vulnerability reporting** ("Report a vulnerability"
  under the repository's *Security* tab), or
- contact the maintainer through the channel listed on the repository's
  GitHub profile.

Please include: what the issue is, how to reproduce it, and the potential
impact. You will get an acknowledgement as soon as the maintainer is able to
respond. ThreadTrace is maintained by a solo developer — there is no SLA, but
genuine security reports are taken seriously and triaged ahead of feature work.

## Supported versions

ThreadTrace is at **v0.1**, a pre-release developer template. Security fixes
land on the latest release. There is no long-term-support branch.

## Data-handling notes

ThreadTrace runs **locally**. It does not phone home, and it transmits data
only to the LLM endpoint you configure. Still, because the data is sensitive,
note the following:

- **Correspondence data is gitignored.** `corpus/raw/` and
  `corpus/organized/` are excluded from version control — real message data
  never enters git when you use the documented layout. Only the fictional
  `examples/` corpus is committed.
- **Per-matter configs are gitignored.** `config/analysis-config.json` may
  name real parties; it is excluded from version control. The committed
  template is `config/analysis-config.example.json`, which carries only
  generic placeholders.
- **API keys are environment-only.** Keys are read from the environment
  variable named by `llm.api_key_env` (`_config.py`). ThreadTrace never reads
  a key from a file in the repo, and you should never commit one. `.env`,
  `keys.json`, `*.key`, and `*.pem` are gitignored as a backstop.
- **Your LLM endpoint sees your data.** The enrichment passes send the text of
  each date's messages to the LLM endpoint you configure. If that endpoint is
  a third-party cloud service, your correspondence is sent there — choose the
  endpoint accordingly. The offline `stub` backend sends nothing anywhere, but
  it is heuristic and not analysis-grade.
- **Generated reports may contain sensitive content.** A report quotes and
  characterizes the correspondence it was built from. Treat `report.md` and
  its chart as sensitive output; do not commit a report built from real data.

## Consent and authorized use

ThreadTrace can analyze correspondence involving people other than the
operator. **You are responsible for confirming you have the legal right to
analyze any correspondence you process with ThreadTrace.** The generated report
carries a standing reminder of this.

ThreadTrace is decision-support and chronology tooling. It is not a diagnosis,
not a clinical or psychological assessment of any person, and not proof of any
fact. Do not represent its output as any of those things.

## Dependencies

ThreadTrace's optional extract/report/test dependencies (matplotlib, pandas,
numpy, openpyxl, pypdf, pytest) are widely used, permissively licensed
open-source packages. Keep them current; security advisories for them are
published through the normal Python ecosystem channels (PyPI, GitHub advisories).
