# Contributing to ThreadTrace

Thanks for your interest in ThreadTrace. It is a small, solo-maintained
open-source project — a fork-and-specialize developer template — and that
shapes how contribution works here.

## The honest expectation

ThreadTrace is maintained by one person, part-time. That means:

- **Bug reports and small, focused fixes are very welcome.**
- **Larger feature contributions** may be slow to review, and may be declined
  if they pull the project away from its deliberately narrow scope. Please
  open an issue to discuss before writing a large PR — it protects your time.
- There is **no SLA**. Issues are triaged as the maintainer has capacity;
  security reports are prioritized (see `SECURITY.md`).

ThreadTrace is built to be **forked**. If you want to take it somewhere the
maintainer would not, that is encouraged — Apache-2.0 exists for exactly that.
A fork is often a better path than a large upstream PR.

## Ways to contribute

- **Report a bug.** Use the bug issue template. A reproduction is worth more
  than a description.
- **Ask an adaptation question.** Use the adaptation-question issue template.
  Other forkers benefit from the answer being public.
- **Fix a bug.** Small PRs with a test are the easiest to accept.
- **Improve the docs.** Corrections, clarifications, and better examples are
  always welcome.
- **Share what you built.** If you forked ThreadTrace for a domain, an issue or
  a discussion describing it helps the project and other users.

## Before you open a pull request

1. **Open an issue first** for anything beyond a small fix.
2. **Run the test suite** — `pytest` — and keep it green. 103 tests today.
3. **Keep the JSON contract stable.** The pipeline stages are filesystem-
   coupled and the `events.json` schema is load-bearing. If you change a
   schema, update `pipeline/quality/schema_validator.py` and the tests.
4. **Match the existing style.** Standard-library-first, defensive `.get()`
   access, clear docstrings. No new heavy dependencies without discussion.
5. **Do not weaken the safety posture.** The "not a diagnosis / not proof"
   disclaimer in the generated report, the gitignored corpus and config, and
   the environment-only key handling are not optional — keep them intact.
6. **No real data.** Never add a non-fictional corpus, real names, real email
   addresses, machine-specific paths, or secrets — to code, tests, or examples.
   The only committed corpus is the fictional one in `examples/`.

## Scope — what ThreadTrace is and is not

ThreadTrace is a two-party correspondence-analysis pipeline. It is decision-
support and chronology tooling. Contributions that add diagnostic or
"personality verdict" features, or that claim the tool *proves* something, are
out of scope by design — see `docs/product-theory.md`.

## Commit and PR hygiene

- One logical change per PR.
- A clear PR description: what changed, why, and how it was tested.
- Reference the issue it addresses.

## Code of conduct

Be respectful and constructive. Assume good faith. The maintainer reserves the
right to close issues or PRs that are abusive, off-topic, or out of scope.

## License of contributions

By contributing, you agree that your contribution is licensed under the
project's Apache-2.0 license (see `LICENSE`).
