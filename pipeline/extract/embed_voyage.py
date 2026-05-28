r"""
Voyage AI Embedding Pipeline -- Generate embeddings for the full corpus.

OPTIONAL COMPONENT. This step requires a paid Voyage AI API key. The rest of
the ThreadTrace pipeline -- ingest, enrich, extract metrics, report -- runs
fully without it. Semantic embeddings are an add-on for similarity search,
not a dependency of the core analysis or the report.

Strategy: Dual embeddings per date
  1. "raw" -- raw conversation messages (what was actually said)
  2. "enrichment" -- all pass outputs + llm_constructs (analytical layer)

Each date gets two embedding vectors, enabling:
  - Searching by conversation content (raw)
  - Searching by analytical patterns, rubrics, scores (enrichment)
  - Combined similarity if both vectors are averaged/weighted at query time

Model: voyage-4-large (1024 dims, 32K context, best quality)
API: POST https://api.voyageai.com/v1/embeddings
Key: from the environment via llm_api_key() -- never read from a file.

Output: <corpus_root>/_synthesis/embeddings_voyage4large.json
  (also copied to a repo-relative reports/embedding-index/ directory)

Rate limits: 3M TPM, 2000 RPM (Tier 1)
  With median ~3K tokens/date, we can batch ~50 dates per request
  and stay well within limits.

Stage of the ThreadTrace Correspondence Intelligence pipeline.
Usage:
  python embed_voyage.py                  # Full run
  python embed_voyage.py --limit 5        # Pilot test
  python embed_voyage.py --resume         # Resume from last checkpoint
  python embed_voyage.py --dry-run        # Preview without API calls
"""

import json
import ssl
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # -> pipeline/
from _config import corpus_root, party_name, llm_api_key, repo_root

# ── Configuration ───────────────────────────────────────────────────────

ORGANIZED = corpus_root()
SYNTHESIS = ORGANIZED / "_synthesis"
SYNTHESIS.mkdir(parents=True, exist_ok=True)

# Repo-relative destination for the embedding index (no absolute paths).
EMBED_DEST = repo_root() / "reports" / "embedding-index"

# Voyage AI
VOYAGE_MODEL = "voyage-4-large"
VOYAGE_URL = "https://api.voyageai.com/v1/embeddings"
VOYAGE_DIMS = 1024  # default for voyage-4-large

# Batching — Voyage allows max 120K tokens per batch for voyage-4-large
# Raw msgs are small (median ~150 tok) → batch of 40 is fine
# Enrichments are larger and variable → use adaptive batching
RAW_BATCH_SIZE = 40  # texts per API call for raw messages
ENR_BATCH_SIZE = 20  # fallback; adaptive batching used in practice
MAX_BATCH_TOKENS = 100_000  # stay safely under 120K limit
REQUEST_DELAY = 0.5  # seconds between requests (conservative for rate limits)

# Output files
OUTPUT_FILE = SYNTHESIS / "embeddings_voyage4large.json"
CHECKPOINT_FILE = SYNTHESIS / "embeddings_checkpoint.json"
LOG_DIR = repo_root() / "reports" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

# Message filtering
REACTION_PREFIXES = ("Liked", "Loved", "Laughed at", "Emphasized", "Disliked", "Questioned")


# ── SSL Context ─────────────────────────────────────────────────────────

def make_ssl_ctx():
    ctx = ssl.create_default_context()
    return ctx

SSL_CTX = make_ssl_ctx()


# ── Data Loading ────────────────────────────────────────────────────────

def load_date_texts(date_dir):
    """Load raw messages and enrichment text for a date.
    Returns (date_str, raw_text, enrichment_text) or None if no content.
    """
    date_str = date_dir.name
    ef = date_dir / "events.json"
    mf = date_dir / "messages.json"

    if not ef.exists():
        return None

    events = json.loads(ef.read_text(encoding="utf-8"))

    # ── Raw messages ──
    msgs = []
    if mf.exists():
        mdata = json.loads(mf.read_text(encoding="utf-8"))
        raw_msgs = mdata.get("messages", mdata) if isinstance(mdata, dict) else mdata
        for m in raw_msgs:
            if m.get("direction") not in ("from", "to"):
                continue
            body = m.get("body", "")
            if body and any(body.startswith(p) for p in REACTION_PREFIXES):
                continue
            if body:
                msgs.append(m)

    if not msgs:
        return None

    # direction "to" = outbound = primary (Party B); "from" = inbound = counterparty (Party A)
    name_primary = party_name("primary")
    name_counterparty = party_name("counterparty")
    raw_lines = []
    for m in msgs:
        speaker = name_primary if m.get("direction") == "to" else name_counterparty
        time_str = m.get("time", "")
        body = m.get("body", "")
        raw_lines.append(f"[{time_str}] {speaker}: {body}")
    raw_text = f"Date: {date_str}\n" + "\n".join(raw_lines)

    # ── Enrichment text ──
    enr_parts = []
    for pk in ("pass1", "pass2", "pass3", "pass4"):
        pd = events.get(pk, {})
        if pd:
            # Remove meta fields to keep signal focused
            clean = {k: v for k, v in pd.items()
                     if k not in ("model", "scored_at", "processing_time_seconds",
                                  "messages_coded", "inference_seconds", "endpoint",
                                  "status", "reason", "group_dates",
                                  "recode_reason", "recode_note", "window_info")}
            if clean:
                enr_parts.append(f"=== {pk} ===\n{json.dumps(clean, indent=1)}")

    lc = events.get("llm_constructs", {})
    if lc:
        clean_lc = {k: v for k, v in lc.items()
                    if k not in ("scored_at", "model")}
        if clean_lc:
            enr_parts.append(f"=== llm_constructs ===\n{json.dumps(clean_lc, indent=1)}")

    enrichment_text = f"Date: {date_str}\n" + "\n\n".join(enr_parts) if enr_parts else ""

    return (date_str, raw_text, enrichment_text)


# ── Voyage API ──────────────────────────────────────────────────────────

def call_voyage(texts, input_type="document"):
    """Call Voyage AI embedding API. Returns list of embedding vectors."""
    payload = json.dumps({
        "model": VOYAGE_MODEL,
        "input": texts,
        "input_type": input_type,
    }).encode("utf-8")

    req = urllib.request.Request(
        VOYAGE_URL,
        data=payload,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {llm_api_key()}",
        },
        method="POST",
    )

    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, context=SSL_CTX, timeout=120) as resp:
                result = json.loads(resp.read().decode("utf-8"))
                embeddings = [item["embedding"] for item in result["data"]]
                usage = result.get("usage", {})
                return embeddings, usage
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            if e.code == 429:
                wait = min(60, 2 ** attempt * 5)
                print(f"    Rate limited (429). Waiting {wait}s...", flush=True)
                time.sleep(wait)
                continue
            elif e.code >= 500:
                wait = 2 ** attempt * 3
                print(f"    Server error {e.code}. Retry in {wait}s...", flush=True)
                time.sleep(wait)
                continue
            else:
                raise RuntimeError(f"Voyage API error {e.code}: {body}")
        except Exception as e:
            if attempt < 4:
                wait = 2 ** attempt * 2
                print(f"    Error: {e}. Retry in {wait}s...", flush=True)
                time.sleep(wait)
                continue
            raise

    raise RuntimeError("Voyage API: max retries exceeded")


# ── Checkpoint Management ───────────────────────────────────────────────

def load_checkpoint():
    """Load checkpoint of already-embedded dates."""
    if CHECKPOINT_FILE.exists():
        return json.loads(CHECKPOINT_FILE.read_text(encoding="utf-8"))
    return {"raw": {}, "enrichment": {}, "total_tokens": 0}


def save_checkpoint(cp):
    """Save checkpoint."""
    CHECKPOINT_FILE.write_text(json.dumps(cp), encoding="utf-8")


# ── Main Pipeline ───────────────────────────────────────────────────────

def main():
    import argparse
    parser = argparse.ArgumentParser(description="Voyage AI embedding pipeline")
    parser.add_argument("--limit", type=int, default=0, help="Limit dates (for testing)")
    parser.add_argument("--resume", action="store_true", help="Resume from checkpoint")
    parser.add_argument("--dry-run", action="store_true", help="Preview without API calls")
    args = parser.parse_args()

    log_path = LOG_DIR / f"embed_voyage_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"

    print("=" * 70)
    print("Voyage AI Embedding Pipeline")
    print(f"  Model: {VOYAGE_MODEL}")
    print(f"  Dimensions: {VOYAGE_DIMS}")
    print("  Strategy: Dual (raw + enrichment)")
    print(f"  Batch sizes: raw={RAW_BATCH_SIZE}, enrichment={ENR_BATCH_SIZE}")
    print(f"  Started: {datetime.now().isoformat()}")
    print("=" * 70)

    # ── Load all date texts ──
    print("\n[1/4] Loading date texts...", flush=True)
    all_dates = []
    for d in sorted(ORGANIZED.iterdir()):
        if not d.is_dir() or d.name.startswith("_") or len(d.name) != 10:
            continue
        result = load_date_texts(d)
        if result:
            all_dates.append(result)

    print(f"  {len(all_dates)} dates with substantive content")

    if args.limit:
        all_dates = all_dates[:args.limit]
        print(f"  Limited to {args.limit} dates")

    # ── Load checkpoint ──
    if args.resume:
        cp = load_checkpoint()
        already_done = set(cp["raw"].keys()) & set(cp["enrichment"].keys())
        all_dates = [(d, r, e) for d, r, e in all_dates if d not in already_done]
        print(f"  Resuming: {len(already_done)} already done, {len(all_dates)} remaining")
    else:
        cp = {"raw": {}, "enrichment": {}, "total_tokens": 0}

    if args.dry_run:
        total_raw_chars = sum(len(r) for _, r, _ in all_dates)
        total_enr_chars = sum(len(e) for _, _, e in all_dates if e)
        print("\n  DRY RUN — would embed:")
        print(f"    {len(all_dates)} dates")
        print(f"    Raw corpus: ~{total_raw_chars // 4:,} tokens")
        print(f"    Enrichment corpus: ~{total_enr_chars // 4:,} tokens")
        print(f"    Total: ~{(total_raw_chars + total_enr_chars) // 4:,} tokens")
        print(f"    Estimated API calls: ~{len(all_dates) // RAW_BATCH_SIZE + len(all_dates) // ENR_BATCH_SIZE + 2}")
        return

    # ── Embed raw messages ──
    print(f"\n[2/4] Embedding raw messages ({len(all_dates)} dates)...", flush=True)
    raw_dates_to_embed = [(d, r) for d, r, e in all_dates if d not in cp["raw"]]
    total_tokens_used = cp["total_tokens"]

    for batch_start in range(0, len(raw_dates_to_embed), RAW_BATCH_SIZE):
        batch = raw_dates_to_embed[batch_start:batch_start + RAW_BATCH_SIZE]
        texts = [r for _, r in batch]
        dates = [d for d, _ in batch]

        batch_num = batch_start // RAW_BATCH_SIZE + 1
        total_batches = (len(raw_dates_to_embed) + RAW_BATCH_SIZE - 1) // RAW_BATCH_SIZE
        print(f"  Batch {batch_num}/{total_batches} ({len(batch)} texts)...", end="", flush=True)

        embeddings, usage = call_voyage(texts, input_type="document")
        tokens = usage.get("total_tokens", 0)
        total_tokens_used += tokens

        for date_str, emb in zip(dates, embeddings):
            cp["raw"][date_str] = emb

        cp["total_tokens"] = total_tokens_used
        save_checkpoint(cp)
        print(f" {tokens:,} tok", flush=True)
        time.sleep(REQUEST_DELAY)

    raw_count = len(cp["raw"])
    print(f"  Raw embeddings: {raw_count}")

    # ── Embed enrichments (adaptive batching to stay under 120K token limit) ──
    print(f"\n[3/4] Embedding enrichments ({len(all_dates)} dates)...", flush=True)
    enr_dates_to_embed = [(d, e) for d, r, e in all_dates if e and d not in cp["enrichment"]]

    batch_num = 0
    i = 0
    while i < len(enr_dates_to_embed):
        # Build batch adaptively based on estimated token count
        batch_dates = []
        batch_texts = []
        batch_est_tokens = 0
        while i < len(enr_dates_to_embed):
            d, e = enr_dates_to_embed[i]
            est = len(e) // 3  # conservative char-to-token estimate
            if batch_est_tokens + est > MAX_BATCH_TOKENS and batch_texts:
                break  # this text would push us over; start new batch
            batch_dates.append(d)
            batch_texts.append(e)
            batch_est_tokens += est
            i += 1

        batch_num += 1
        print(f"  Batch {batch_num} ({len(batch_texts)} texts, ~{batch_est_tokens:,} est tok)...", end="", flush=True)

        embeddings, usage = call_voyage(batch_texts, input_type="document")
        tokens = usage.get("total_tokens", 0)
        total_tokens_used += tokens

        for date_str, emb in zip(batch_dates, embeddings):
            cp["enrichment"][date_str] = emb

        cp["total_tokens"] = total_tokens_used
        save_checkpoint(cp)
        print(f" {tokens:,} tok", flush=True)
        time.sleep(REQUEST_DELAY)

    enr_count = len(cp["enrichment"])
    print(f"  Enrichment embeddings: {enr_count}")

    # ── Write final output ──
    print("\n[4/4] Writing output...", flush=True)

    output = {
        "model": VOYAGE_MODEL,
        "dimension": VOYAGE_DIMS,
        "strategy": "dual",
        "layers": ["raw", "enrichment"],
        "count": len(cp["raw"]),
        "total_tokens": total_tokens_used,
        "created": datetime.now().isoformat(),
        "entries": {}
    }

    # Merge raw + enrichment into per-date entries
    all_embedded_dates = sorted(set(list(cp["raw"].keys()) + list(cp["enrichment"].keys())))
    for date_str in all_embedded_dates:
        entry = {}
        if date_str in cp["raw"]:
            entry["raw"] = cp["raw"][date_str]
        if date_str in cp["enrichment"]:
            entry["enrichment"] = cp["enrichment"][date_str]
        output["entries"][date_str] = entry

    # Write to synthesis
    OUTPUT_FILE.write_text(json.dumps(output), encoding="utf-8")
    size_mb = OUTPUT_FILE.stat().st_size / (1024 * 1024)
    print(f"  {OUTPUT_FILE} ({size_mb:.1f} MB)")

    # Copy to the repo-relative embedding-index directory
    EMBED_DEST.mkdir(parents=True, exist_ok=True)
    dest = EMBED_DEST / "embeddings_voyage4large.json"
    dest.write_text(json.dumps(output), encoding="utf-8")
    print(f"  -> {dest}")

    # Also write a lightweight metadata file (without the actual vectors)
    meta = {k: v for k, v in output.items() if k != "entries"}
    meta["dates"] = all_embedded_dates
    meta_path = EMBED_DEST / "embedding_metadata.json"
    meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(f"  → {meta_path}")

    # Clean up checkpoint
    if CHECKPOINT_FILE.exists():
        CHECKPOINT_FILE.unlink()
        print("  Checkpoint cleaned up")

    # ── Summary ──
    print(f"\n{'=' * 70}")
    print("EMBEDDING COMPLETE")
    print(f"{'=' * 70}")
    print(f"  Model:         {VOYAGE_MODEL}")
    print(f"  Dates:         {len(all_embedded_dates)}")
    print(f"  Raw vectors:   {len(cp['raw'])}")
    print(f"  Enrich vectors:{len(cp['enrichment'])}")
    print(f"  Total tokens:  {total_tokens_used:,}")
    print(f"  Output:        {OUTPUT_FILE}")
    print(f"  Index copy:    {dest}")
    print(f"  Finished:      {datetime.now().isoformat()}")

    # Write log
    log_path.write_text(
        f"Voyage Embedding Run\n"
        f"Model: {VOYAGE_MODEL}\n"
        f"Dates: {len(all_embedded_dates)}\n"
        f"Tokens: {total_tokens_used:,}\n"
        f"Finished: {datetime.now().isoformat()}\n",
        encoding="utf-8"
    )


if __name__ == "__main__":
    main()
