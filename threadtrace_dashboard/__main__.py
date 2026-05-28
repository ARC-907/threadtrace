# -*- coding: utf-8 -*-
"""``python -m threadtrace_dashboard`` entry point.

Equivalent to invoking the ``threadtrace-dashboard`` console script. Boots
uvicorn on ``127.0.0.1:9220`` and serves the static SPA plus the JSON API.
"""
from __future__ import annotations

from .app import run

if __name__ == "__main__":
    run()
