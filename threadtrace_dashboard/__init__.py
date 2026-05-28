# -*- coding: utf-8 -*-
"""ThreadTrace Dashboard — a read-only FastAPI viewer for pipeline reports.

This module is a sibling to ``pipeline/``. It deliberately does **not** import
from ``pipeline/``; the dashboard reads files the pipeline has already
produced on disk. That preserves the filesystem-coupled stage doctrine
documented in ``docs/architecture.md`` — the dashboard is just another
consumer of corpus output.

Public surface:

    from threadtrace_dashboard import create_app, run, __version__

``create_app()`` builds and returns a FastAPI application. ``run()`` is the
console-script entry point that boots uvicorn on ``127.0.0.1:9220``.

Read-only by design. There are no write endpoints, no form submissions, and
no state mutations. Local-trust posture; see the comment block at the top of
``app.py`` before exposing this beyond localhost.
"""
from __future__ import annotations

__version__ = "0.1.0"

from .app import create_app, run

__all__ = ["create_app", "run", "__version__"]
