# -*- coding: utf-8 -*-
"""ThreadTrace pipeline configuration.

Single source of truth for party identity, corpus location, and LLM endpoints.
Every pipeline stage imports from here instead of hardcoding values.

Standalone scripts under pipeline/<stage>/ load this with:

    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
    from _config import (corpus_root, party_name, relationship_context,
                         llm_endpoints, llm_api_key)

Config resolution order:
    1. config/analysis-config.json   (per-matter, gitignored)
    2. config/analysis-config.example.json   (committed template / fallback)
"""
import json
import os
from pathlib import Path

_PIPELINE_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _PIPELINE_DIR.parent
_CONFIG_DIR = _REPO_ROOT / "config"


def _load_raw():
    real = _CONFIG_DIR / "analysis-config.json"
    example = _CONFIG_DIR / "analysis-config.example.json"
    path = real if real.exists() else example
    if not path.exists():
        raise FileNotFoundError(
            f"No config found. Expected {real} or {example}."
        )
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f), path


_RAW, CONFIG_PATH = _load_raw()


# ── Corpus ────────────────────────────────────────────────────────────────
def corpus_root() -> Path:
    """Absolute path to the organized corpus (date-keyed message/event store)."""
    p = Path(_RAW.get("corpus_path", "corpus/organized"))
    return p if p.is_absolute() else (_REPO_ROOT / p)


def repo_root() -> Path:
    return _REPO_ROOT


# ── Parties ───────────────────────────────────────────────────────────────
def parties() -> list:
    """All configured parties."""
    return list(_RAW.get("parties", []))


def party(key: str) -> dict:
    """Look up a party by id ('party_a') or role ('primary'/'counterparty')."""
    for p in parties():
        if p.get("id") == key or p.get("role") == key:
            return p
    raise KeyError(f"no configured party matching {key!r}")


def party_name(key: str) -> str:
    """Display name for a party id or role."""
    return party(key).get("display_name", key)


def party_a() -> dict:
    """Counterparty side — inbound messages ('from' direction)."""
    return party("counterparty")


def party_b() -> dict:
    """Primary side — the corpus owner ('to' direction)."""
    return party("primary")


def relationship_context() -> str:
    """Short, neutral description of the parties' relationship, injected into
    enrichment prompts. Configurable per matter."""
    return _RAW.get("relationship_context",
                    "two parties in an ongoing correspondence")


def analysis_goals() -> list:
    return list(_RAW.get("analysis_goals", []))


# ── LLM ───────────────────────────────────────────────────────────────────
def llm_config() -> dict:
    return dict(_RAW.get("llm", {}))


def llm_backend() -> str:
    """'cloud', 'local', or 'stub'."""
    return _RAW.get("llm", {}).get("backend", "cloud")


def llm_endpoints() -> list:
    """Configured inference endpoints (url, model, workers, ...)."""
    return list(_RAW.get("llm", {}).get("endpoints", []))


def llm_api_key() -> str:
    """API key for the LLM backend, read from the environment.

    The variable name is configurable via llm.api_key_env. Keys are NEVER
    stored in the repo or the config file.
    """
    env_var = _RAW.get("llm", {}).get("api_key_env", "THREADTRACE_LLM_KEY")
    return os.environ.get(env_var, "")
