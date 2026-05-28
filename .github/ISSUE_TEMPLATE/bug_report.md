---
name: Bug report
about: Something in the pipeline does not work as documented
title: "[bug] "
labels: bug
assignees: ''
---

## What happened

A clear description of the bug.

## What you expected

What you expected to happen instead.

## Reproduction

Steps to reproduce — the more concrete, the faster this can be fixed:

1. Pipeline stage and command run (e.g. `python pipeline/report/build_report.py ...`)
2. Input shape (CSV/TXT/PDF; do **not** paste real correspondence — a small
   fictional snippet that triggers the bug is ideal)
3. What you saw

```
paste the error or unexpected output here
```

## Environment

- ThreadTrace version / commit:
- Python version (tested range is 3.10–3.14):
- OS:
- LLM backend (`stub` / `local` / cloud-proxy):

## Notes

- Please do not paste real, private correspondence into a public issue.
- If this is a security vulnerability, do **not** file it here — see
  `SECURITY.md` for private reporting.
