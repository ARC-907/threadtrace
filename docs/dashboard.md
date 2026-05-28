# ThreadTrace Dashboard

A small read-only viewer for the reports the ThreadTrace pipeline produces.
It is a sibling to `pipeline/` — it reads files the pipeline has already
written and renders them in a browser. The pipeline itself still runs from
the CLI.

> **v0.1 — read-only viewer.** No write endpoints, no form submissions, no
> running the pipeline from the UI. Those are the v0.2+ roadmap.

## What it does

- **Lists matters.** Any directory under the configured corpus root that
  contains `report.md` shows up as a matter.
- **Renders reports.** The committed `report.md` is rendered to HTML —
  timeline table, issue summary, sentiment trajectory, and the load-bearing
  "decision support, not diagnosis" disclaimer all flow through unmodified.
- **Serves the sentiment chart.** The matplotlib PNG that ships beside the
  report is exposed at a per-matter route.
- **Renders the sources attestation.** The academic-framework credit list at
  `reference/SOURCES.md` is rendered as a viewable page in each matter view.

That is the whole v0.1 surface.

## What it does **not** do

- Run the pipeline (ingest, enrich, extract, report) from the UI
- Edit the SOURCES.md form
- Authenticate users
- Search across matters
- Mutate any file on disk

If you need any of those, you are on v0.2+ territory; open an issue.

## Running it

```bash
# from the repo root, install the dashboard deps if you haven't already
pip install -r requirements.txt

# default — discover matters under ./examples/
python -m threadtrace_dashboard.app

# or pip-install for the console script
pip install -e .
threadtrace-dashboard
```

Either invocation binds to `http://127.0.0.1:9220`. The committed
`examples/sample-report/` matter shows up out of the box — no configuration
required.

### Pointing at your own matters

Set `THREADTRACE_CORPUS_ROOT` to a directory whose immediate subdirectories
contain a `report.md`:

```bash
export THREADTRACE_CORPUS_ROOT=/path/to/your/matters
threadtrace-dashboard
```

The expected shape, mirroring `examples/sample-report/`:

```
<corpus-root>/<matter-slug>/
    report.md            # required — discovery key
    sentiment.png        # optional — chart shown beside the report
    organized/           # optional — date-keyed corpus (not rendered in v0.1)
```

A directory without `report.md` is silently skipped — there is nothing to
render. Run the pipeline against your corpus first to produce a `report.md`,
then point the dashboard at it.

## Security posture

**Local-trust, single-user.** The dashboard:

- Binds to `127.0.0.1` by default; nothing on your network sees it.
- Has **no authentication.** It assumes whoever can reach 127.0.0.1 is
  authorized — a single-operator local-trust posture.
- Serves only `report.md`, `reference/SOURCES.md`, and per-matter
  `sentiment.png` — not the whole matter directory.
- Escapes HTML when rendering markdown (via mistune's `escape=True`).

**Before exposing this beyond localhost** you should at minimum:

1. Put a reverse proxy with TLS and HTTP basic auth in front of it.
2. Tighten the permissive CORS in `threadtrace_dashboard/app.py`.
3. Decide whether matter slugs leaking via the URL are acceptable for
   your matter-confidentiality posture; rename them if not.

## Files

```
threadtrace_dashboard/
    __init__.py            # package metadata, public re-exports
    app.py                 # FastAPI factory, routes, run() entry point
    matter_discovery.py    # corpus-root scan, slug → Matter resolution
    static/
        index.html         # single-page Alpine.js + Tailwind UI
        styles.css         # minimal overrides for the rendered report
```

`pyproject.toml` provides the `threadtrace-dashboard` console-script entry.
`tests/test_dashboard.py` exercises the routes against the committed sample
matter.

## Routes

| Method | Path | Returns |
|---|---|---|
| GET | `/healthz` | `{"status": "ok", "version": "..."}` |
| GET | `/` | The single-page dashboard HTML |
| GET | `/styles.css` | Dashboard styles |
| GET | `/api/matters` | JSON: discovered matters |
| GET | `/api/matter/{slug}` | JSON: a single matter's metadata |
| GET | `/api/matter/{slug}/report` | HTML: rendered `report.md` |
| GET | `/api/matter/{slug}/sources` | HTML: rendered `reference/SOURCES.md` |
| GET | `/matter/{slug}/sentiment.png` | The matter's sentiment chart |

All routes are GET. There are no write endpoints in v0.1.

## Roadmap

- **v0.2** — search across rendered reports
- **v0.3** — render the sources attestation as an editable form (still
  client-only; persistence comes later)
- **v0.5** — run the pipeline from the UI for a single matter
- **v0.7** — multi-user / auth / SaaS posture

These move as the pipeline's report parts 4–6 (commitment ledger, evidence
packet, escalation summary) land in v1.5 of the pipeline. The dashboard
gates on having something more to show, not on the UI being possible.
