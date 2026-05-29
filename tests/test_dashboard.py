# -*- coding: utf-8 -*-
"""Smoke tests for the dashboard.

These exercise the FastAPI app factory in isolation (no uvicorn, no network)
via Starlette's test client. They cover the contract surface:

    * the app factory builds
    * /healthz is a working liveness probe
    * the static dashboard is served at /
    * the matter list discovers the committed sample
    * rendering a matter's report returns its actual content
    * the sources attestation route returns the reference markdown
    * the mutation endpoints round-trip when given a valid CSRF token
    * the security middleware rejects mutations with a bad/missing token
      or a disallowed Origin
    * the subprocess-launching /run endpoint refuses without ?confirm=true

The pipeline data-plane tests live in the other ``test_*.py`` files in
this directory; the dashboard tests cover the viewer + mutation plane.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from threadtrace_dashboard import create_app


def _fetch_csrf(client: TestClient) -> dict:
    """Return ``{"X-CSRF-Token": "..."}`` for the live app behind *client*."""
    resp = client.get("/api/csrf")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    return {body["header"]: body["token"]}


_REPO = Path(__file__).resolve().parents[1]
_EXAMPLES_DIR = _REPO / "examples"
_SAMPLE_SLUG = "sample-report"
_PRO_PRESETS_DIR = _REPO / "pro-bundle" / "config-presets"
_HAS_PRO_PRESETS = _PRO_PRESETS_DIR.is_dir() and any(
    _PRO_PRESETS_DIR.glob("*.json")
)
_pro_required = pytest.mark.skipif(
    not _HAS_PRO_PRESETS,
    reason="pro-bundle/config-presets/ not present in this checkout",
)


@pytest.fixture()
def client(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """Build a fresh app with the corpus root pointing at ``examples/``.

    Using a fixture (rather than module-level) lets each test bring up a
    clean app, and monkeypatch lets the env-var change be scoped to the
    test — no global leakage into the pipeline tests that run in the same
    pytest session.
    """
    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(_EXAMPLES_DIR))
    app = create_app()
    with TestClient(app) as c:
        yield c


def test_health_endpoint(client: TestClient) -> None:
    resp = client.get("/healthz")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert "version" in body


def test_root_serves_dashboard_html(client: TestClient) -> None:
    resp = client.get("/")
    assert resp.status_code == 200
    body = resp.text
    # The static dashboard identifies itself prominently and wires Alpine.
    assert "ThreadTrace Dashboard" in body
    assert "alpinejs" in body.lower()


def test_matter_list_includes_sample(client: TestClient) -> None:
    resp = client.get("/api/matters")
    assert resp.status_code == 200
    data = resp.json()
    assert data["count"] >= 1
    slugs = [m["slug"] for m in data["matters"]]
    assert _SAMPLE_SLUG in slugs, f"sample matter missing from {slugs}"

    sample = next(m for m in data["matters"] if m["slug"] == _SAMPLE_SLUG)
    # Title should come from the report's H1, not the slug fallback.
    assert "ThreadTrace" in sample["title"]
    assert sample["has_sentiment_chart"] is True


def test_matter_report_renders_with_disclaimer(client: TestClient) -> None:
    resp = client.get(f"/api/matter/{_SAMPLE_SLUG}/report")
    assert resp.status_code == 200
    html = resp.text
    # The report's H1 made it through mistune.
    assert "ThreadTrace Correspondence Report" in html
    # The load-bearing disclaimer must not have been stripped.
    assert "decision-support" in html.lower() or "decision support" in html.lower()
    assert "not a diagnosis" in html.lower()
    # The relative sentiment.png reference was rewritten to the per-matter
    # route so the browser actually fetches the chart.
    assert f"/matter/{_SAMPLE_SLUG}/sentiment.png" in html


def test_sources_attestation_renders(client: TestClient) -> None:
    resp = client.get(f"/api/matter/{_SAMPLE_SLUG}/sources")
    assert resp.status_code == 200
    html = resp.text
    # The attestation credits framework authors by name; pick a stable one.
    assert "Gricean" in html or "Speech Act" in html


def test_sentiment_chart_served(client: TestClient) -> None:
    resp = client.get(f"/matter/{_SAMPLE_SLUG}/sentiment.png")
    assert resp.status_code == 200
    assert resp.headers["content-type"] == "image/png"
    # Real PNG file — should have the 8-byte PNG signature at the start.
    assert resp.content[:8] == b"\x89PNG\r\n\x1a\n"


def test_unknown_matter_returns_404(client: TestClient) -> None:
    resp = client.get("/api/matter/does-not-exist")
    assert resp.status_code == 404


def test_path_traversal_slug_rejected(client: TestClient) -> None:
    # Slug that tries to escape the corpus root must not resolve.
    # FastAPI will treat ``..`` literally in the path component; the
    # matter_discovery guard turns it into a 404.
    resp = client.get("/api/matter/..%2F..%2Fetc")
    assert resp.status_code == 404


# ── New API surface (config + presets + pipeline tasks) ────────────────────
def test_matters_list_includes_stats(client: TestClient) -> None:
    resp = client.get("/api/matters")
    assert resp.status_code == 200
    data = resp.json()
    sample = next(m for m in data["matters"] if m["slug"] == _SAMPLE_SLUG)
    assert "stats" in sample
    stats = sample["stats"]
    # The sample corpus has 13 dates; assert the shape, not the exact count
    # (so re-enriching the sample doesn't break this test).
    assert isinstance(stats["message_count"], int)
    assert isinstance(stats["date_count"], int)
    assert stats["date_count"] >= 1
    # Sample corpus has both parties present.
    assert "party_a" in stats["parties"]
    assert "party_b" in stats["parties"]


def test_config_get_returns_config(client: TestClient) -> None:
    resp = client.get(f"/api/matter/{_SAMPLE_SLUG}/config")
    assert resp.status_code == 200
    data = resp.json()
    assert data["slug"] == _SAMPLE_SLUG
    assert "config" in data
    # Either a per-matter copy or the global fallback must produce a dict.
    assert isinstance(data["config"], dict)


def test_presets_list_endpoint_responds(client: TestClient) -> None:
    """The presets endpoint must return 200 with a list, even when empty."""
    resp = client.get("/api/configs/presets")
    assert resp.status_code == 200
    data = resp.json()
    assert "presets" in data
    assert isinstance(data["presets"], list)


@_pro_required
def test_presets_list_includes_pro_presets(client: TestClient) -> None:
    resp = client.get("/api/configs/presets")
    assert resp.status_code == 200
    data = resp.json()
    names = {p["name"] for p in data["presets"]}
    # All three Pro presets should be discoverable.
    assert "vendor-dispute" in names
    assert "sales-pipeline" in names
    assert "internal-team" in names


@_pro_required
def test_preset_read_returns_full_json(client: TestClient) -> None:
    resp = client.get("/api/configs/presets/vendor-dispute")
    assert resp.status_code == 200
    data = resp.json()
    assert data.get("_preset", "").startswith("vendor-dispute")
    assert isinstance(data.get("parties"), list)


def test_preset_invalid_name_returns_400(client: TestClient) -> None:
    # Path traversal in the preset name must be rejected.
    resp = client.get("/api/configs/presets/..%2Fsecret")
    assert resp.status_code in (400, 404)


@_pro_required
def test_apply_preset_writes_matter_config(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stand up a writable matter clone so apply-preset can actually persist."""
    # Build a minimal matter that satisfies discover_matters().
    matter_dir = tmp_path / "writable-matter"
    (matter_dir / "organized").mkdir(parents=True)
    (matter_dir / "report.md").write_text(
        "# Writable Matter\n\nbody\n", encoding="utf-8"
    )

    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(tmp_path))
    app = create_app()
    with TestClient(app) as c:
        headers = _fetch_csrf(c)
        resp = c.post(
            "/api/matter/writable-matter/apply-preset",
            json={"preset": "vendor-dispute"},
            headers=headers,
        )
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["ok"] is True
        cfg_path = Path(data["config_path"])
        assert cfg_path.is_file()
        body = cfg_path.read_text(encoding="utf-8")
        assert "vendor-dispute" in body


def test_config_post_then_get_round_trip(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    matter_dir = tmp_path / "rw-matter"
    (matter_dir / "organized").mkdir(parents=True)
    (matter_dir / "report.md").write_text(
        "# RW Matter\n\nbody\n", encoding="utf-8"
    )

    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(tmp_path))
    app = create_app()
    payload = {"product": "ThreadTrace", "relationship_context": "test ctx",
               "parties": [], "llm": {"backend": "stub"}}
    with TestClient(app) as c:
        headers = _fetch_csrf(c)
        resp = c.post("/api/matter/rw-matter/config", json=payload, headers=headers)
        assert resp.status_code == 200, resp.text
        resp2 = c.get("/api/matter/rw-matter/config")
        assert resp2.status_code == 200
        data = resp2.json()
        assert data["config"]["relationship_context"] == "test ctx"


def test_sync_index_task(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sync-index endpoint should produce a real _index.sqlite file."""
    import json as _json

    matter_dir = tmp_path / "sync-matter"
    (matter_dir / "organized" / "2026-05-01").mkdir(parents=True)
    (matter_dir / "report.md").write_text("# Sync Matter\nbody\n", encoding="utf-8")
    (matter_dir / "organized" / "2026-05-01" / "messages.json").write_text(
        _json.dumps({
            "date": "2026-05-01",
            "messages": [
                {"idx": 0, "time": "09:00", "direction": "to",
                 "type": "text", "body": "Hi."},
            ],
        }),
        encoding="utf-8",
    )

    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(tmp_path))
    app = create_app()
    with TestClient(app) as c:
        headers = _fetch_csrf(c)
        resp = c.post("/api/matter/sync-matter/sync-index", headers=headers)
        assert resp.status_code == 200, resp.text
        task_id = resp.json()["task_id"]

        # Poll until the task completes.
        import time as _time
        for _ in range(50):
            poll = c.get(f"/api/tasks/{task_id}").json()
            if poll["status"] in ("done", "error"):
                break
            _time.sleep(0.1)
        assert poll["status"] == "done", poll
        assert (matter_dir / "organized" / "_index.sqlite").is_file()


def test_task_not_found_404(client: TestClient) -> None:
    resp = client.get("/api/tasks/00000000-0000-0000-0000-000000000000")
    assert resp.status_code == 404


def test_list_tasks_returns_array(client: TestClient) -> None:
    resp = client.get("/api/tasks")
    assert resp.status_code == 200
    body = resp.json()
    assert "tasks" in body
    assert isinstance(body["tasks"], list)


# ── Security middleware: CSRF + Origin + confirm guard ─────────────────────
def test_csrf_endpoint_issues_token(client: TestClient) -> None:
    """GET /api/csrf must return a non-empty token + the header name."""
    resp = client.get("/api/csrf")
    assert resp.status_code == 200
    data = resp.json()
    assert data["header"] == "X-CSRF-Token"
    assert isinstance(data["token"], str) and len(data["token"]) >= 16


def test_post_without_csrf_is_rejected(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A POST with no X-CSRF-Token header must return 403."""
    matter_dir = tmp_path / "no-csrf"
    (matter_dir / "organized").mkdir(parents=True)
    (matter_dir / "report.md").write_text("# x\n", encoding="utf-8")
    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(tmp_path))
    app = create_app()
    with TestClient(app) as c:
        # No headers param at all — the testclient origin is allowed, but
        # the missing CSRF token must still trip the middleware.
        resp = c.post("/api/matter/no-csrf/config", json={"x": 1})
        assert resp.status_code == 403
        assert "csrf" in resp.json().get("detail", "").lower()


def test_post_with_wrong_csrf_is_rejected(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A POST with a wrong X-CSRF-Token value must return 403."""
    matter_dir = tmp_path / "bad-csrf"
    (matter_dir / "organized").mkdir(parents=True)
    (matter_dir / "report.md").write_text("# x\n", encoding="utf-8")
    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(tmp_path))
    app = create_app()
    with TestClient(app) as c:
        _fetch_csrf(c)  # warm the token, then send a wrong one
        resp = c.post(
            "/api/matter/bad-csrf/config",
            json={"x": 1},
            headers={"X-CSRF-Token": "not-the-real-token"},
        )
        assert resp.status_code == 403


def test_post_with_bad_origin_is_rejected(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A POST with a non-allowlisted Origin must return 403."""
    matter_dir = tmp_path / "bad-origin"
    (matter_dir / "organized").mkdir(parents=True)
    (matter_dir / "report.md").write_text("# x\n", encoding="utf-8")
    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(tmp_path))
    app = create_app()
    with TestClient(app) as c:
        headers = _fetch_csrf(c)
        headers["Origin"] = "https://evil.example"
        resp = c.post("/api/matter/bad-origin/config", json={"x": 1}, headers=headers)
        assert resp.status_code == 403
        assert "origin" in resp.json().get("detail", "").lower()


def test_post_with_good_origin_and_csrf_passes(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An allowlisted Origin + the real token must succeed."""
    matter_dir = tmp_path / "good-origin"
    (matter_dir / "organized").mkdir(parents=True)
    (matter_dir / "report.md").write_text("# x\n", encoding="utf-8")
    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(tmp_path))
    app = create_app()
    with TestClient(app) as c:
        headers = _fetch_csrf(c)
        headers["Origin"] = "http://127.0.0.1:9220"
        resp = c.post(
            "/api/matter/good-origin/config",
            json={"x": 1},
            headers=headers,
        )
        assert resp.status_code == 200, resp.text


def test_run_endpoint_requires_confirm(
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST /run must reject without ?confirm=true even with a valid token."""
    matter_dir = tmp_path / "needs-confirm"
    (matter_dir / "organized").mkdir(parents=True)
    (matter_dir / "report.md").write_text("# x\n", encoding="utf-8")
    monkeypatch.setenv("THREADTRACE_CORPUS_ROOT", str(tmp_path))
    app = create_app()
    with TestClient(app) as c:
        headers = _fetch_csrf(c)
        # Missing confirm — subprocess launch must NOT proceed.
        resp = c.post("/api/matter/needs-confirm/run", headers=headers)
        assert resp.status_code == 400
        assert "confirm" in resp.json().get("detail", "").lower()
        # With confirm=true the launch goes through (queues a task).
        resp2 = c.post(
            "/api/matter/needs-confirm/run?confirm=true",
            headers=headers,
        )
        assert resp2.status_code == 200, resp2.text


def test_get_requests_do_not_require_csrf(client: TestClient) -> None:
    """The CSRF check must NOT apply to read methods — the static dashboard,
    matter list, and report renderer must still work with no token."""
    # No CSRF header anywhere, GET /healthz and GET /api/matters both work.
    assert client.get("/healthz").status_code == 200
    assert client.get("/api/matters").status_code == 200
