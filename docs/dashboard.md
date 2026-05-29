# ThreadTrace Dashboard

A small browser-based control panel for the ThreadTrace pipeline. It is a
sibling to `pipeline/` — it reads the files the pipeline has produced,
renders them in a browser, and exposes a small set of mutation endpoints
so a single local operator can edit a matter's config, apply a Pro preset,
re-render the report, sync the SQLite index, or kick off a pipeline run
from the UI. The pipeline still runs end-to-end from the CLI; the
dashboard is a control plane on top of it, not a replacement for it.

> **v0.1 — single-operator local control panel.** Binds to `127.0.0.1`
> with no authentication; mutations are gated by an Origin check, a
> per-process CSRF token, and (for the subprocess-launching `/run`
> endpoint) an explicit `?confirm=true` query param.

## What it does

- **Lists matters.** Any directory under the configured corpus root that
  contains `report.md` shows up as a matter, with per-matter stats
  (message count, date range, parties, enrichment progress).
- **Renders reports.** The committed `report.md` is rendered to HTML —
  timeline table, issue summary, sentiment trajectory, and the load-bearing
  "decision support, not diagnosis" disclaimer all flow through unmodified.
- **Serves the sentiment chart.** The matplotlib PNG that ships beside the
  report is exposed at a per-matter route.
- **Renders the sources attestation.** The academic-framework credit list at
  `reference/SOURCES.md` is rendered as a viewable page in each matter view.
- **Edits the per-matter analysis config.** A JSON editor reads
  `<matter>/analysis-config.json` (falling back to the global one), lets you
  edit it, and `POST`s the result back. The global config is left alone for
  legacy single-matter workflows.
- **Applies a Pro preset.** The Pro bundle's `config-presets/*.json` files
  are listed and one can be applied to the active matter in one click.
- **Re-renders the report.** A "Re-render charts" button launches
  `build_report.py` as a background subprocess and streams the log.
- **Syncs the SQLite index.** A "Sync index" button rebuilds
  `<matter>/organized/_index.sqlite`.
- **Runs the pipeline.** A guarded "Run pipeline" button launches
  `stub_enrich.py` + `build_report.py` as background subprocesses on the
  selected matter. This endpoint requires `?confirm=true` so accidental
  triggers via stale browser tabs are harder.

## What it does **not** do

- Authenticate users (single-operator, localhost-only posture — see
  *Security posture* below).
- Search across matters (v0.2+).
- Edit `reference/SOURCES.md` (v0.3+).
- Multi-user / SaaS posture (v0.7+).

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

**Local-trust, single-user, with cross-origin mutation defenses.** The
dashboard exposes mutation endpoints (config write, preset apply,
report re-render, index sync, pipeline run), so it cannot rely on the
"reads only" posture of an earlier v0.1. Instead it stacks three small
defenses on top of the `127.0.0.1` bind:

- **Origin allowlist.** Any `POST` whose `Origin` (or `Referer`) header is
  set to something other than `http://127.0.0.1[:port]` or
  `http://localhost[:port]` is rejected with `403`. A request with neither
  header is treated as same-origin or non-browser (the CSRF check below
  is what stops same-origin attacks).
- **Per-process CSRF token.** `GET /api/csrf` issues a token; every
  mutating request must echo it in the `X-CSRF-Token` header. The front-end
  fetches the token once at boot. A drive-by-localhost page cannot read
  the token (cross-origin script can't see the JSON body), so it can't
  forge a valid mutating request.
- **Subprocess-launch confirm flag.** `POST /api/matter/{slug}/run` —
  the endpoint that launches Python subprocesses on the host — additionally
  requires `?confirm=true`. The "Run pipeline" button supplies it; a
  curl call must supply it explicitly.
- **CORS allowlist.** `CORSMiddleware` is restricted to the same
  127.0.0.1/localhost origin list (no `*`).

Plus the standing posture:

- Binds to `127.0.0.1` by default; nothing on your network sees it.
- Has **no authentication.** A single operator with shell access on the
  host is assumed.
- Serves only `report.md`, `reference/SOURCES.md`, and per-matter
  `sentiment.png` — not the whole matter directory.
- Escapes HTML when rendering markdown (via mistune's `escape=True`).
- `_read_preset()` and `matter_discovery.find_matter()` reject slugs
  containing `..`, `/`, or `\\` and verify the resolved path stays under
  the corpus root.

**Before exposing this beyond localhost** you should at minimum:

1. Put a reverse proxy with TLS and HTTP basic auth in front of it.
2. Widen the Origin/CORS allowlist to the proxy's external hostname.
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

### Read endpoints (no CSRF token required)

| Method | Path | Returns |
|---|---|---|
| GET | `/healthz` | `{"status": "ok", "version": "..."}` |
| GET | `/` | The single-page dashboard HTML |
| GET | `/styles.css` | Dashboard styles |
| GET | `/api/csrf` | `{"token": "...", "header": "X-CSRF-Token"}` |
| GET | `/api/matters` | JSON: discovered matters + per-matter stats |
| GET | `/api/matter/{slug}` | JSON: a single matter's metadata + stats |
| GET | `/api/matter/{slug}/report` | HTML: rendered `report.md` |
| GET | `/api/matter/{slug}/sources` | HTML: rendered `reference/SOURCES.md` |
| GET | `/api/matter/{slug}/config` | JSON: matter's analysis config |
| GET | `/api/configs/presets` | JSON: list of Pro config presets |
| GET | `/api/configs/presets/{name}` | JSON: one preset's full content |
| GET | `/api/tasks` | JSON: list of background pipeline tasks |
| GET | `/api/tasks/{task_id}` | JSON: one task's state + log |
| GET | `/matter/{slug}/sentiment.png` | The matter's sentiment chart |
| GET | `/matter/{slug}/report` | HTML: rendered `report.md` (clean URL) |

### Mutating endpoints (CSRF token + allowlisted Origin required)

| Method | Path | Effect |
|---|---|---|
| POST | `/api/matter/{slug}/config` | Replace `<matter>/analysis-config.json` |
| POST | `/api/matter/{slug}/apply-preset` | Copy a Pro preset into the matter's config |
| POST | `/api/matter/{slug}/run?confirm=true` | Launch `stub_enrich.py` + `build_report.py` as background subprocesses |
| POST | `/api/matter/{slug}/rerender-charts` | Launch `build_report.py` only (charts + report) |
| POST | `/api/matter/{slug}/sync-index` | Rebuild `<matter>/organized/_index.sqlite` |

Mutating requests must include the `X-CSRF-Token` header (value obtained
from `GET /api/csrf`) and an allowlisted `Origin`. See
*Security posture* above for the threat model these defenses address.

## Roadmap

- **v0.2** — search across rendered reports
- **v0.3** — render the sources attestation as an editable form (still
  client-only; persistence comes later)
- **v0.5** — full LLM-backed enrichment from the UI (today's `/run` uses
  the offline stub backend)
- **v0.7** — multi-user / auth / SaaS posture

These move as the pipeline's report parts 4–6 (commitment ledger, evidence
packet, escalation summary) land in v1.5 of the pipeline. The dashboard
gates on having something more to show, not on the UI being possible.
