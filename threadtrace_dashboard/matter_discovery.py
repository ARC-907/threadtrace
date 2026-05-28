# -*- coding: utf-8 -*-
"""Matter discovery — scan the corpus root for renderable reports.

A "matter" is any directory directly under the configured corpus root that
contains a ``report.md`` file. The pipeline writes that file as its final
artifact (see ``pipeline/report/build_report.py``), so the presence of
``report.md`` is the dashboard's contract for "this directory is showable."

The committed sample at ``examples/sample-report/`` matches that shape, which
is why the dashboard defaults its corpus root to ``examples/`` — the sample
matter appears out of the box with no configuration.

This module performs **filesystem reads only**. No imports from ``pipeline/``,
no mutations to anything on disk.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import List, Optional


# Match ATX-style H1 ("# Title") at the start of a line, ignoring trailing
# space and any trailing closing-hash sequence Markdown allows.
_H1 = re.compile(r"^#\s+(?P<title>.+?)\s*#*\s*$", re.MULTILINE)


@dataclass(frozen=True)
class Matter:
    """A discovered matter — a directory the dashboard can render."""

    slug: str
    title: str
    report_path: Path
    sentiment_path: Optional[Path]
    organized_path: Optional[Path]
    modified_unix: float

    def to_dict(self) -> dict:
        """Serialize for the JSON API. Paths are stringified for transport."""
        d = asdict(self)
        d["report_path"] = str(self.report_path)
        d["sentiment_path"] = (
            str(self.sentiment_path) if self.sentiment_path else None
        )
        d["organized_path"] = (
            str(self.organized_path) if self.organized_path else None
        )
        d["has_sentiment_chart"] = self.sentiment_path is not None
        return d


def corpus_root_from_env(default: Path) -> Path:
    """Resolve the corpus root from the ``THREADTRACE_CORPUS_ROOT`` env var.

    Falls back to *default* when the env var is unset or empty. The returned
    path is **not** required to exist; callers should handle the missing
    directory case (typically by returning an empty matter list).
    """
    raw = os.environ.get("THREADTRACE_CORPUS_ROOT", "").strip()
    if not raw:
        return default
    return Path(raw).expanduser().resolve()


def _extract_title(report_path: Path, slug_fallback: str) -> str:
    """Return the first H1 in *report_path*, falling back to a humanized slug.

    Reads only the first 4 KB — every report we ship leads with its title in
    the opening line, and capping the read keeps a malformed or massive file
    from blowing up discovery.
    """
    try:
        with report_path.open("r", encoding="utf-8") as fh:
            head = fh.read(4096)
    except OSError:
        return slug_fallback.replace("-", " ").title()

    match = _H1.search(head)
    if match:
        return match.group("title").strip()
    return slug_fallback.replace("-", " ").title()


def discover_matters(corpus_root: Path) -> List[Matter]:
    """Return matters under *corpus_root*, newest-modified first.

    A directory qualifies as a matter when it directly contains ``report.md``.
    Hidden directories (leading dot) are skipped — keeps ``.git``,
    ``.pytest_cache``, etc. out of the listing.
    """
    if not corpus_root.exists() or not corpus_root.is_dir():
        return []

    matters: List[Matter] = []
    for entry in sorted(corpus_root.iterdir()):
        if not entry.is_dir():
            continue
        if entry.name.startswith("."):
            continue

        report = entry / "report.md"
        if not report.is_file():
            continue

        sentiment = entry / "sentiment.png"
        organized = entry / "organized"

        matters.append(
            Matter(
                slug=entry.name,
                title=_extract_title(report, entry.name),
                report_path=report,
                sentiment_path=sentiment if sentiment.is_file() else None,
                organized_path=organized if organized.is_dir() else None,
                modified_unix=report.stat().st_mtime,
            )
        )

    matters.sort(key=lambda m: m.modified_unix, reverse=True)
    return matters


def find_matter(corpus_root: Path, slug: str) -> Optional[Matter]:
    """Return the matter with *slug* under *corpus_root*, or ``None``.

    Slug lookup is exact-match and path-traversal-safe — we reject any slug
    that contains a separator or resolves outside *corpus_root*.
    """
    if not slug or "/" in slug or "\\" in slug or slug in ("..", "."):
        return None

    candidate = (corpus_root / slug).resolve()
    try:
        candidate.relative_to(corpus_root.resolve())
    except ValueError:
        # Slug escaped the corpus root via symlink or relative traversal.
        return None

    if not candidate.is_dir():
        return None

    report = candidate / "report.md"
    if not report.is_file():
        return None

    sentiment = candidate / "sentiment.png"
    organized = candidate / "organized"

    return Matter(
        slug=slug,
        title=_extract_title(report, slug),
        report_path=report,
        sentiment_path=sentiment if sentiment.is_file() else None,
        organized_path=organized if organized.is_dir() else None,
        modified_unix=report.stat().st_mtime,
    )
