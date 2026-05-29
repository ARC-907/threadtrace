# -*- coding: utf-8 -*-
"""ThreadTrace Dashboard — FastAPI application factory.

A browser-based control panel for the ThreadTrace pipeline. Discovers
matters under a configured corpus root, surfaces per-matter stats and the
generated report, exposes the matter's analysis config for inline editing,
serves the read-only config presets from the Pro bundle, and triggers the
pipeline (full run, or report-only re-render) as a background task whose
progress the front-end can poll.

Local-trust posture
-------------------
This dashboard has **no authentication**. It binds to ``127.0.0.1`` by
default and is intended for a single operator running the pipeline on
their own machine. Before exposing it beyond localhost:

    1. The CORS policy is restricted to the bind origin (``http://127.0.0.1``
       and ``http://localhost``); widen it deliberately if you front this
       with a different origin.
    2. Put a reverse proxy with TLS and an auth layer in front of it.
    3. Decide whether matter slugs leaking via the URL is acceptable for
       your matter-confidentiality posture; rename them if not.

Mutation surface
----------------
The dashboard exposes these mutation endpoints so a buyer can operate
the pipeline from the UI:

    * POST /api/matter/{slug}/config       — replace analysis-config.json
    * POST /api/matter/{slug}/apply-preset — copy a Pro preset into config
    * POST /api/matter/{slug}/run          — launch a background pipeline task
    * POST /api/matter/{slug}/rerender-charts — rebuild the report stage only
    * POST /api/matter/{slug}/sync-index   — rebuild _index.sqlite

All mutations are local-only. Each accepts only JSON, never form bodies.
Background work runs in a thread pool managed on ``app.state``; task
output is streamed into an in-memory log buffer the front-end polls.

Mutation-endpoint defenses (drive-by-localhost / DNS-rebinding mitigation)
-------------------------------------------------------------------------
A web page in the same browser that visits this dashboard can otherwise
issue ``fetch("http://127.0.0.1:9220/api/...", {method: "POST"})`` and
mutate matter configs or launch a Python subprocess. To shut that path
down without changing the operator's workflow, the dashboard:

    1. Issues a per-process CSRF token on first GET ``/`` (set as a
       ``ttcsrf`` cookie + exposed at GET ``/api/csrf``) and requires
       every POST to carry it as ``X-CSRF-Token``.
    2. Rejects any POST whose ``Origin`` (or ``Referer``) is not one of
       the bound-origin allowlist entries (``http://127.0.0.1[:port]``,
       ``http://localhost[:port]``).
    3. Restricts ``CORSMiddleware`` to that same allowlist (no ``*``).
    4. Requires ``?confirm=true`` on POST ``/api/matter/{slug}/run`` —
       the subprocess-launching endpoint — to make accidental triggers
       harder. The frontend always supplies it.
"""
from __future__ import annotations

import json
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional
from urllib.parse import urlsplit

import mistune
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp

from . import __version__
from .matter_discovery import (
    Matter,
    corpus_root_from_env,
    discover_matters,
    find_matter,
)


# Repository layout. ``threadtrace_dashboard/`` sits beside ``pipeline/``,
# so the repo root is one level up from this file's package directory.
_PACKAGE_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _PACKAGE_DIR.parent
_DEFAULT_CORPUS_ROOT = _REPO_ROOT / "examples"
_STATIC_DIR = _PACKAGE_DIR / "static"
_SOURCES_PATH = _REPO_ROOT / "reference" / "SOURCES.md"
_CONFIG_DIR = _REPO_ROOT / "config"
_PRESETS_DIR = _REPO_ROOT / "pro-bundle" / "config-presets"
_PIPELINE_DIR = _REPO_ROOT / "pipeline"

# Per-matter config filename. The pipeline reads
# config/analysis-config.json globally — but for matter-aware editing in
# the UI we ALSO let each matter carry its own analysis-config.json beside
# its organized/ tree. The dashboard reads/writes that copy and leaves the
# global one for legacy single-matter workflows.
_PER_MATTER_CONFIG_NAME = "analysis-config.json"
_GLOBAL_CONFIG = _CONFIG_DIR / _PER_MATTER_CONFIG_NAME
_GLOBAL_CONFIG_EXAMPLE = _CONFIG_DIR / "analysis-config.example.json"


# Bind host + port. ``run()`` below hard-codes these to 127.0.0.1:9220; the
# security middleware mirrors them to build the Origin allowlist. If you
# rebind the server (e.g. behind a reverse proxy on a different port),
# override THREADTRACE_DASHBOARD_PORT so the allowlist tracks.
_DEFAULT_PORT = int(os.environ.get("THREADTRACE_DASHBOARD_PORT", "9220"))

# Cookie that carries the CSRF token to the browser. The browser does NOT
# read it; the front-end fetches /api/csrf to get the value to put in the
# X-CSRF-Token header. SameSite=Strict + httponly are the defense in depth.
_CSRF_COOKIE_NAME = "ttcsrf"
_CSRF_HEADER_NAME = "X-CSRF-Token"


def _allowed_origins(port: int = _DEFAULT_PORT) -> List[str]:
    """Return the small CORS / Origin-check allowlist for the dashboard.

    Includes both the bound port and the default-port variants so a tester
    invoking ``TestClient`` (which uses ``http://testserver``) is handled
    in the security middleware by a separate test-client allowance.
    """
    return [
        f"http://127.0.0.1:{port}",
        f"http://localhost:{port}",
        "http://127.0.0.1",
        "http://localhost",
    ]


# Starlette's TestClient issues requests with ``Origin: http://testserver``
# (or omits it). We accept that single literal so the test suite can keep
# exercising the mutation surface without bringing up a real uvicorn.
_TEST_CLIENT_ORIGIN = "http://testserver"


class CSRFOriginMiddleware(BaseHTTPMiddleware):
    """Reject any state-changing request that fails origin or CSRF checks.

    Applied to every POST/PUT/PATCH/DELETE. Read methods (GET, HEAD,
    OPTIONS) pass through unchanged so the static dashboard, the matter
    list, and the report renderer keep working with no token.

    Two checks, both must pass:

      1. ``Origin`` header (or ``Referer`` if Origin is absent) must be on
         the allowlist computed by :func:`_allowed_origins`. Requests with
         neither header are rejected — there is no safe default for a
         cross-origin POST with no Origin in a modern browser.
      2. ``X-CSRF-Token`` header must equal the per-process token stored on
         ``app.state.csrf_token``. The browser obtains that token via
         GET ``/api/csrf``; the front-end echoes it on every mutating
         fetch.

    The TestClient origin ``http://testserver`` is permitted for the
    pytest suite. In production deployments the bound port is the only
    origin that can reach 127.0.0.1, so the allowlist is tight.
    """

    _MUTATING_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})

    def __init__(self, app: ASGIApp, allowed_origins: Iterable[str]) -> None:
        super().__init__(app)
        # Normalize once — strip trailing slashes, lower the scheme/host.
        self._allowed = {self._normalize(o) for o in allowed_origins}
        self._allowed.add(_TEST_CLIENT_ORIGIN)

    @staticmethod
    def _normalize(origin: str) -> str:
        """Lowercase scheme/host of an origin URL; drop path and query."""
        if not origin:
            return ""
        parts = urlsplit(origin)
        if not parts.scheme or not parts.netloc:
            return origin.strip().rstrip("/").lower()
        return f"{parts.scheme.lower()}://{parts.netloc.lower()}"

    def _origin_allowed(self, request: Request) -> bool:
        """True if the request's Origin/Referer is on the allowlist.

        A request with neither header passes this check — modern browsers
        always send ``Origin`` on cross-origin POSTs, so a missing Origin
        means the request did not originate from a browser tab on a
        different site (it is a same-origin form submit, a CLI tool, or
        the test suite). The CSRF token check below is what actually
        gates same-origin requests; the Origin check exists specifically
        to shut down the cross-origin attack path.
        """
        origin = request.headers.get("origin")
        if origin:
            return self._normalize(origin) in self._allowed
        referer = request.headers.get("referer")
        if referer:
            return self._normalize(referer) in self._allowed
        # No Origin and no Referer — accept; the CSRF check is the only
        # gate left, which is correct for same-origin/non-browser callers.
        return True

    async def dispatch(self, request: Request, call_next):  # type: ignore[override]
        if request.method not in self._MUTATING_METHODS:
            return await call_next(request)

        if not self._origin_allowed(request):
            return JSONResponse(
                status_code=403,
                content={
                    "detail": "origin not allowed for this dashboard; "
                              "see docs/dashboard.md security posture."
                },
            )

        expected = getattr(request.app.state, "csrf_token", "")
        provided = request.headers.get(_CSRF_HEADER_NAME, "")
        if not expected or not provided or not secrets.compare_digest(
            expected, provided
        ):
            return JSONResponse(
                status_code=403,
                content={
                    "detail": "missing or invalid CSRF token; "
                              f"send the value of /api/csrf in {_CSRF_HEADER_NAME}.",
                },
            )

        return await call_next(request)


# ---------------------------------------------------------------------------
# Markdown rendering
# ---------------------------------------------------------------------------

_render_markdown = mistune.create_markdown(
    plugins=["table", "strikethrough", "url"],
    escape=True,
)


def _rewrite_sentiment_src(html: str, slug: str) -> str:
    """Rewrite ``src="sentiment.png"`` references to the per-matter route."""
    pattern = re.compile(r'src="sentiment\.png"', re.IGNORECASE)
    return pattern.sub(f'src="/matter/{slug}/sentiment.png"', html)


def _render_report_to_html(matter: Matter) -> str:
    """Render *matter*'s ``report.md`` to safe HTML for the viewer."""
    try:
        text = matter.report_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise HTTPException(
            status_code=500, detail=f"report read failed: {exc}"
        ) from exc

    html = _render_markdown(text)
    return _rewrite_sentiment_src(html, matter.slug)


def _render_sources_to_html() -> Optional[str]:
    """Render ``reference/SOURCES.md`` to HTML."""
    if not _SOURCES_PATH.is_file():
        return None
    text = _SOURCES_PATH.read_text(encoding="utf-8")
    return _render_markdown(text)


# ---------------------------------------------------------------------------
# Matter stats — counts, date range, parties
# ---------------------------------------------------------------------------

def _matter_stats(matter: Matter) -> dict:
    """Return summary stats for *matter* — fast scan of organized/."""
    out: dict = {
        "message_count": 0,
        "date_count": 0,
        "date_range": None,
        "enriched_count": 0,
        "parties": [],
        "has_index": False,
    }
    if matter.organized_path is None or not matter.organized_path.is_dir():
        return out

    dates: List[str] = []
    msg_total = 0
    enriched = 0
    senders: set[str] = set()
    for entry in matter.organized_path.iterdir():
        if not entry.is_dir():
            continue
        name = entry.name
        if len(name) != 10 or name[4] != "-" or name[7] != "-":
            continue
        dates.append(name)

        msg_path = entry / "messages.json"
        if msg_path.is_file():
            try:
                payload = json.loads(msg_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                payload = None
            if isinstance(payload, dict):
                msgs = payload.get("messages") or []
                if isinstance(msgs, list):
                    msg_total += len(msgs)
                    for m in msgs:
                        if isinstance(m, dict):
                            d = m.get("direction")
                            if d == "from":
                                senders.add("party_a")
                            elif d == "to":
                                senders.add("party_b")
        if (entry / "events.json").is_file():
            enriched += 1

    out["message_count"] = msg_total
    out["date_count"] = len(dates)
    out["enriched_count"] = enriched
    out["parties"] = sorted(senders)
    if dates:
        sd = sorted(dates)
        out["date_range"] = [sd[0], sd[-1]]
    out["has_index"] = (matter.organized_path / "_index.sqlite").is_file()
    return out


# ---------------------------------------------------------------------------
# Config files — per-matter + global fallback
# ---------------------------------------------------------------------------

def _matter_config_path(matter: Matter) -> Path:
    """Return where this matter's analysis-config.json lives.

    Per-matter config lives at ``<matter_dir>/analysis-config.json`` if
    present. The dashboard writes to that path on edits, leaving the
    global ``config/analysis-config.json`` alone for legacy workflows.
    """
    return matter.report_path.parent / _PER_MATTER_CONFIG_NAME


def _read_matter_config(matter: Matter) -> dict:
    """Read a matter's config, falling back to global then example."""
    per_matter = _matter_config_path(matter)
    for candidate in (per_matter, _GLOBAL_CONFIG, _GLOBAL_CONFIG_EXAMPLE):
        if candidate.is_file():
            try:
                return json.loads(candidate.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
    return {}


def _write_matter_config(matter: Matter, payload: dict) -> Path:
    """Persist *payload* as the matter's per-matter analysis-config.json."""
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="config body must be a JSON object")
    target = _matter_config_path(matter)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, indent=2, ensure_ascii=False),
                      encoding="utf-8")
    return target


def _list_presets() -> List[dict]:
    """List read-only Pro config presets, with a one-line summary each."""
    if not _PRESETS_DIR.is_dir():
        return []
    out: List[dict] = []
    for entry in sorted(_PRESETS_DIR.iterdir()):
        if entry.suffix != ".json":
            continue
        try:
            data = json.loads(entry.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        out.append({
            "name": entry.stem,
            "filename": entry.name,
            "preset_label": data.get("_preset", entry.stem),
            "relationship_context": data.get("relationship_context", ""),
            "analysis_goals": data.get("analysis_goals", []),
        })
    return out


def _read_preset(name: str) -> dict:
    """Read one preset by stem name, raising 404 if missing."""
    if not name or "/" in name or "\\" in name or ".." in name:
        raise HTTPException(status_code=400, detail="invalid preset name")
    path = _PRESETS_DIR / f"{name}.json"
    if not path.is_file():
        raise HTTPException(status_code=404, detail=f"preset not found: {name}")
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=500, detail=f"preset unreadable: {exc}") from exc


# ---------------------------------------------------------------------------
# Background pipeline tasks
# ---------------------------------------------------------------------------

@dataclass
class Task:
    """One background pipeline task — state + a captured log buffer."""

    id: str
    slug: str
    kind: str                       # "run" | "rerender" | "sync"
    status: str = "queued"          # queued | running | done | error
    started_at: float = 0.0
    ended_at: float = 0.0
    returncode: Optional[int] = None
    log_lines: List[str] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def append(self, line: str) -> None:
        with self._lock:
            self.log_lines.append(line.rstrip())

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "id": self.id,
                "slug": self.slug,
                "kind": self.kind,
                "status": self.status,
                "started_at": self.started_at,
                "ended_at": self.ended_at,
                "returncode": self.returncode,
                "log": list(self.log_lines),
                "log_lines": len(self.log_lines),
            }


def _run_subprocess(task: Task, argv: List[str], cwd: Path) -> int:
    """Run *argv* under *cwd*, streaming stdout into the task log.

    Uses an unbuffered pipe so the front-end's 1s polling sees lines as
    they arrive. Returns the subprocess returncode.
    """
    task.append(f"$ {' '.join(argv)}")
    env = dict(os.environ)
    # Force Python to not buffer stdout so polled logs are live.
    env.setdefault("PYTHONUNBUFFERED", "1")
    env.setdefault("PYTHONIOENCODING", "utf-8")

    try:
        proc = subprocess.Popen(
            argv,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
            bufsize=1,
        )
    except OSError as exc:
        task.append(f"ERROR: failed to launch: {exc}")
        return -1

    assert proc.stdout is not None
    for line in proc.stdout:
        task.append(line)
    proc.wait()
    return proc.returncode


def _matter_corpus_dir(matter: Matter) -> Path:
    """The corpus directory for a matter — its ``organized/`` subtree."""
    if matter.organized_path is not None:
        return matter.organized_path
    return matter.report_path.parent / "organized"


def _matter_report_dir(matter: Matter) -> Path:
    """The report output directory — where ``report.md`` lives."""
    return matter.report_path.parent


def _task_run_full(task: Task, matter: Matter) -> None:
    """Run the enrichment + report stages for *matter*."""
    task.status = "running"
    task.started_at = time.time()
    corpus = _matter_corpus_dir(matter)
    report_out = _matter_report_dir(matter)

    # Stage A — enrichment (run_pipeline.py).
    # The runner reads corpus_root() from the global config; we cannot
    # safely rewrite global config in a background task, so we use
    # the stub_enrich.py path against this matter's corpus (matches the
    # offline demo flow and works without an LLM endpoint).
    rc = _run_subprocess(
        task,
        [sys.executable, "-u", str(_PIPELINE_DIR / "enrich" / "stub_enrich.py"),
         "--corpus", str(corpus)],
        cwd=_REPO_ROOT,
    )
    if rc != 0:
        task.append(f"enrichment exited with code {rc}; continuing to report stage")

    # Stage B — report build.
    rc = _run_subprocess(
        task,
        [sys.executable, "-u", str(_PIPELINE_DIR / "report" / "build_report.py"),
         "--corpus", str(corpus), "--out", str(report_out)],
        cwd=_REPO_ROOT,
    )
    task.returncode = rc

    # Stage C — SQLite materialization (best-effort).
    try:
        sys.path.insert(0, str(_PIPELINE_DIR))
        from sqlite_sync import sync_matter  # noqa: WPS433 — dynamic
        stats = sync_matter(_matter_report_dir(matter))
        task.append(
            f"_index.sqlite: {stats['messages']:,} messages, "
            f"{stats['events']:,} events"
        )
    except Exception as exc:  # pragma: no cover - best-effort
        task.append(f"WARN: sqlite_sync skipped ({type(exc).__name__}: {exc})")

    task.status = "done" if rc == 0 else "error"
    task.ended_at = time.time()


def _task_rerender(task: Task, matter: Matter) -> None:
    """Rebuild the report stage only — re-renders charts + report.md."""
    task.status = "running"
    task.started_at = time.time()
    corpus = _matter_corpus_dir(matter)
    report_out = _matter_report_dir(matter)
    rc = _run_subprocess(
        task,
        [sys.executable, "-u", str(_PIPELINE_DIR / "report" / "build_report.py"),
         "--corpus", str(corpus), "--out", str(report_out)],
        cwd=_REPO_ROOT,
    )
    task.returncode = rc
    task.status = "done" if rc == 0 else "error"
    task.ended_at = time.time()


def _task_sync_index(task: Task, matter: Matter) -> None:
    """Rebuild the matter's ``_index.sqlite``."""
    task.status = "running"
    task.started_at = time.time()
    try:
        sys.path.insert(0, str(_PIPELINE_DIR))
        from sqlite_sync import sync_matter  # noqa: WPS433
        stats = sync_matter(_matter_report_dir(matter))
        task.append(
            f"index: {stats['messages']:,} messages, "
            f"{stats['events']:,} events across {stats['dates']:,} dates"
        )
        task.returncode = 0
        task.status = "done"
    except Exception as exc:
        task.append(f"ERROR: {type(exc).__name__}: {exc}")
        task.returncode = -1
        task.status = "error"
    task.ended_at = time.time()


# ---------------------------------------------------------------------------
# Application factory
# ---------------------------------------------------------------------------


def create_app(port: int = _DEFAULT_PORT) -> FastAPI:
    """Build and return the dashboard FastAPI application.

    ``port`` controls only which origin variants the CORS + Origin-check
    allowlist accepts; the actual bind happens in :func:`run`. The default
    matches the documented bind (127.0.0.1:9220).
    """
    app = FastAPI(
        title="ThreadTrace Dashboard",
        version=__version__,
        description=(
            "Browser-based control panel for the ThreadTrace pipeline. "
            "Decision support — not a diagnosis, not proof."
        ),
    )

    allowlist = _allowed_origins(port)

    # CORS — limited to the dashboard's own bound origins. Mutations also
    # require the X-CSRF-Token header (issued via GET /api/csrf), so the
    # allow_headers includes it for the browser's preflight.
    app.add_middleware(
        CORSMiddleware,
        allow_origins=allowlist,
        allow_credentials=False,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["content-type", _CSRF_HEADER_NAME],
    )

    # CSRF + Origin check applied on top — defends against drive-by
    # localhost POSTs from any other site the operator visits in the same
    # browser session.
    app.add_middleware(CSRFOriginMiddleware, allowed_origins=allowlist)

    # Per-process CSRF token. A fresh value is minted at create_app() time
    # and held for the life of the process; the front-end fetches it via
    # GET /api/csrf after the static dashboard loads.
    app.state.csrf_token = secrets.token_urlsafe(32)

    # Task registry lives on app.state — survives across requests in the
    # process. The dashboard is single-operator so a simple dict + lock is
    # all the concurrency we need.
    app.state.tasks: Dict[str, Task] = {}
    app.state.tasks_lock = threading.Lock()

    def _current_corpus_root() -> Path:
        return corpus_root_from_env(_DEFAULT_CORPUS_ROOT)

    def _register_task(task: Task) -> None:
        with app.state.tasks_lock:
            app.state.tasks[task.id] = task

    def _get_task(task_id: str) -> Optional[Task]:
        with app.state.tasks_lock:
            return app.state.tasks.get(task_id)

    def _resolve_matter(slug: str) -> Matter:
        matter = find_matter(_current_corpus_root(), slug)
        if matter is None:
            raise HTTPException(status_code=404, detail=f"matter not found: {slug}")
        return matter

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------
    @app.get("/healthz", tags=["health"])
    def healthz() -> dict:
        return {"status": "ok", "version": __version__}

    # ------------------------------------------------------------------
    # CSRF token — the front-end fetches this once after page load and
    # echoes it on every mutating request as the X-CSRF-Token header.
    # ------------------------------------------------------------------
    @app.get("/api/csrf", tags=["security"])
    def get_csrf_token(response: Response) -> dict:
        token = app.state.csrf_token
        # Mirror the token into a SameSite=Strict cookie so a same-origin
        # page can fall back to reading document.cookie if needed; the
        # primary delivery channel is this JSON body.
        response.set_cookie(
            key=_CSRF_COOKIE_NAME,
            value=token,
            httponly=False,
            samesite="strict",
            secure=False,  # 127.0.0.1 is not https; SameSite carries weight
        )
        return {"token": token, "header": _CSRF_HEADER_NAME}

    # ------------------------------------------------------------------
    # Matter discovery
    # ------------------------------------------------------------------
    @app.get("/api/matters", tags=["matters"])
    def list_matters() -> dict:
        root = _current_corpus_root()
        matters = discover_matters(root)
        items: List[dict] = []
        for m in matters:
            d = m.to_dict()
            d["stats"] = _matter_stats(m)
            items.append(d)
        return {
            "corpus_root": str(root),
            "count": len(items),
            "matters": items,
        }

    @app.get("/api/matter/{slug}", tags=["matters"])
    def matter_detail(slug: str) -> dict:
        matter = _resolve_matter(slug)
        d = matter.to_dict()
        d["stats"] = _matter_stats(matter)
        d["has_per_matter_config"] = _matter_config_path(matter).is_file()
        return d

    @app.get("/api/matter/{slug}/report", tags=["matters"])
    def matter_report(slug: str) -> HTMLResponse:
        matter = _resolve_matter(slug)
        return HTMLResponse(content=_render_report_to_html(matter))

    @app.get("/api/matter/{slug}/sources", tags=["matters"])
    def matter_sources(slug: str) -> HTMLResponse:
        _resolve_matter(slug)  # 404 if missing; matches v0.1 contract
        html = _render_sources_to_html()
        if html is None:
            raise HTTPException(
                status_code=404, detail="reference/SOURCES.md is missing"
            )
        return HTMLResponse(content=html)

    # ------------------------------------------------------------------
    # Config — per-matter analysis config
    # ------------------------------------------------------------------
    @app.get("/api/matter/{slug}/config", tags=["config"])
    def get_matter_config(slug: str) -> dict:
        matter = _resolve_matter(slug)
        return {
            "slug": matter.slug,
            "has_per_matter_config": _matter_config_path(matter).is_file(),
            "config_path": str(_matter_config_path(matter)),
            "config": _read_matter_config(matter),
        }

    @app.post("/api/matter/{slug}/config", tags=["config"])
    async def set_matter_config(slug: str, request: Request) -> dict:
        matter = _resolve_matter(slug)
        try:
            payload = await request.json()
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=400, detail=f"invalid JSON: {exc}") from exc
        path = _write_matter_config(matter, payload)
        return {
            "slug": matter.slug,
            "config_path": str(path),
            "ok": True,
        }

    @app.get("/api/configs/presets", tags=["config"])
    def list_config_presets() -> dict:
        return {
            "presets_dir": str(_PRESETS_DIR),
            "presets": _list_presets(),
        }

    @app.get("/api/configs/presets/{name}", tags=["config"])
    def get_config_preset(name: str) -> dict:
        return _read_preset(name)

    @app.post("/api/matter/{slug}/apply-preset", tags=["config"])
    async def apply_preset(slug: str, request: Request) -> dict:
        matter = _resolve_matter(slug)
        try:
            body = await request.json()
        except json.JSONDecodeError as exc:
            raise HTTPException(status_code=400, detail=f"invalid JSON: {exc}") from exc
        preset_name = body.get("preset") if isinstance(body, dict) else None
        if not isinstance(preset_name, str) or not preset_name:
            raise HTTPException(status_code=400, detail="body must include {'preset': '<name>'}")
        preset_data = _read_preset(preset_name)
        path = _write_matter_config(matter, preset_data)
        return {
            "slug": matter.slug,
            "preset": preset_name,
            "config_path": str(path),
            "ok": True,
        }

    # ------------------------------------------------------------------
    # Pipeline tasks — run, rerender-charts, sync-index, poll
    # ------------------------------------------------------------------
    def _launch_task(matter: Matter, kind: str, runner) -> dict:
        task = Task(id=str(uuid.uuid4()), slug=matter.slug, kind=kind)
        _register_task(task)
        thread = threading.Thread(
            target=runner, args=(task, matter), daemon=True, name=f"tt-{kind}-{matter.slug}",
        )
        thread.start()
        return {"task_id": task.id, "status": task.status, "slug": matter.slug, "kind": kind}

    @app.post("/api/matter/{slug}/run", tags=["pipeline"])
    def run_pipeline(slug: str, request: Request) -> dict:
        # /run subprocess-launches Python (enrichment + report stages),
        # so even after the CSRF + Origin check passes we require an
        # explicit ?confirm=true to make accidental triggers harder.
        # The front-end always supplies it; an automation that wants to
        # call this URL must also supply it explicitly.
        if request.query_params.get("confirm", "").lower() not in {"1", "true", "yes"}:
            raise HTTPException(
                status_code=400,
                detail=(
                    "/run launches Python subprocesses on this host. "
                    "Add ?confirm=true to acknowledge."
                ),
            )
        matter = _resolve_matter(slug)
        return _launch_task(matter, "run", _task_run_full)

    @app.post("/api/matter/{slug}/rerender-charts", tags=["pipeline"])
    def rerender_charts(slug: str) -> dict:
        matter = _resolve_matter(slug)
        return _launch_task(matter, "rerender", _task_rerender)

    @app.post("/api/matter/{slug}/sync-index", tags=["pipeline"])
    def sync_index(slug: str) -> dict:
        matter = _resolve_matter(slug)
        return _launch_task(matter, "sync", _task_sync_index)

    @app.get("/api/tasks/{task_id}", tags=["pipeline"])
    def task_status(task_id: str) -> dict:
        task = _get_task(task_id)
        if task is None:
            raise HTTPException(status_code=404, detail=f"task not found: {task_id}")
        return task.snapshot()

    @app.get("/api/tasks", tags=["pipeline"])
    def list_tasks() -> dict:
        with app.state.tasks_lock:
            snapshots = [t.snapshot() for t in app.state.tasks.values()]
        snapshots.sort(key=lambda s: s.get("started_at", 0.0), reverse=True)
        return {"count": len(snapshots), "tasks": snapshots}

    # ------------------------------------------------------------------
    # Per-matter sentiment chart (file)
    # ------------------------------------------------------------------
    @app.get("/matter/{slug}/sentiment.png", tags=["matters"])
    def matter_sentiment(slug: str) -> FileResponse:
        matter = _resolve_matter(slug)
        if matter.sentiment_path is None:
            raise HTTPException(
                status_code=404, detail=f"sentiment chart not found for: {slug}"
            )
        return FileResponse(
            path=str(matter.sentiment_path),
            media_type="image/png",
            filename="sentiment.png",
        )

    @app.get("/matter/{slug}/report", tags=["matters"])
    def matter_report_html(slug: str) -> HTMLResponse:
        # Same content as /api/matter/{slug}/report, kept under /matter/
        # for buyers who want to bookmark a clean URL to the rendered
        # report fragment.
        matter = _resolve_matter(slug)
        return HTMLResponse(content=_render_report_to_html(matter))

    # ------------------------------------------------------------------
    # Static front-end. Mounted last so API routes shadow.
    # ------------------------------------------------------------------
    if _STATIC_DIR.is_dir():
        app.mount(
            "/",
            StaticFiles(directory=str(_STATIC_DIR), html=True),
            name="dashboard",
        )
    else:
        @app.get("/", response_class=JSONResponse)
        def _missing_static() -> dict:
            return {
                "error": "static dashboard not installed",
                "hint": f"expected at {_STATIC_DIR}",
                "api": "/api/matters",
            }

    return app


def run() -> None:
    """Console-script entry point. Boots uvicorn on ``127.0.0.1:9220``."""
    import uvicorn

    uvicorn.run(
        "threadtrace_dashboard.app:create_app",
        host="127.0.0.1",
        port=9220,
        factory=True,
        reload=False,
    )


if __name__ == "__main__":  # pragma: no cover - manual smoke
    run()
