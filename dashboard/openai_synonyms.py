"""LLM-powered query expansion for max-coverage Google Maps scrapes.

Given a base query like "HVAC contractor", returns the base + ~7 semantic
variants ("HVAC repair", "heating contractor", "AC installation", ...).
Each variant hits Google Maps' independent 100-result frame, so combining
them multiplies total unique businesses captured by 3-5x.

Results are cached in SQLite — same input → same output, never repeat an
LLM call for the same query.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CACHE_DB = PROJECT_ROOT / ".cache" / "query_synonyms.sqlite3"

PROMPT_TEMPLATE = """You are helping maximize coverage of a Google Maps business scrape.

Given the base business search "{query}", return up to {n_extra} additional Google Maps search queries that:
- Cover the same business intent (same kind of business — not adjacent industries)
- Use synonyms, sub-categories, and related services people search for
- Are short phrases people actually type into Google Maps
- Do NOT include the original query

Respond with a JSON object of shape:
  {{"variants": ["...", "...", ...]}}

Example for "dentist":
  {{"variants": ["dental clinic", "orthodontist", "cosmetic dentist", "pediatric dentist", "dental implants", "emergency dentist", "dental hygienist"]}}
"""


def is_configured() -> bool:
    return bool(os.environ.get("OPENAI_API_KEY"))


def _cache_conn() -> sqlite3.Connection:
    CACHE_DB.parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(CACHE_DB)
    c.execute(
        """
        CREATE TABLE IF NOT EXISTS expansions (
            query_hash TEXT PRIMARY KEY,
            query TEXT NOT NULL,
            variants_json TEXT NOT NULL,
            created_at TEXT NOT NULL DEFAULT (datetime('now'))
        )
        """
    )
    return c


def _cache_get(key: str) -> list[str] | None:
    try:
        with _cache_conn() as c:
            row = c.execute(
                "SELECT variants_json FROM expansions WHERE query_hash = ?", (key,)
            ).fetchone()
            if row:
                v = json.loads(row[0])
                return v if isinstance(v, list) and v else None
    except Exception:
        pass
    return None


def _cache_put(key: str, query: str, variants: list[str]) -> None:
    try:
        with _cache_conn() as c:
            c.execute(
                "INSERT INTO expansions (query_hash, query, variants_json) "
                "VALUES (?, ?, ?) "
                "ON CONFLICT(query_hash) DO UPDATE SET "
                "variants_json = excluded.variants_json",
                (key, query, json.dumps(variants)),
            )
    except Exception:
        pass


def expand_query(query: str, total: int = 8) -> list[str]:
    """Return [query, variant1, variant2, ...] up to `total` entries.

    Falls back to [query] on any error (no key, LLM down, malformed response)
    so the caller can always use the return value as the variants list.
    """
    query = (query or "").strip()
    if not query:
        return []

    cache_key = hashlib.sha256(f"v1|{query}|{total}".encode()).hexdigest()
    cached = _cache_get(cache_key)
    if cached:
        return cached

    if not is_configured():
        return [query]

    try:
        from openai import OpenAI
        client = OpenAI(api_key=os.environ["OPENAI_API_KEY"])
        resp = client.chat.completions.create(
            model="gpt-4o-mini",
            messages=[
                {
                    "role": "user",
                    "content": PROMPT_TEMPLATE.format(
                        query=query, n_extra=max(total - 1, 1)
                    ),
                }
            ],
            temperature=0.3,
            response_format={"type": "json_object"},
        )
        content = resp.choices[0].message.content or "{}"
        parsed = json.loads(content)
        raw_variants = parsed.get("variants") if isinstance(parsed, dict) else None
        if not isinstance(raw_variants, list):
            raw_variants = []
    except Exception as exc:
        print(f"[synonyms] expansion error for {query!r}: {exc}")
        raw_variants = []

    # Dedup case-insensitively, keep original query first
    out: list[str] = []
    seen: set[str] = set()
    for v in [query, *raw_variants]:
        if not isinstance(v, str):
            continue
        v = v.strip()
        if not v:
            continue
        kv = v.lower()
        if kv in seen:
            continue
        seen.add(kv)
        out.append(v)
        if len(out) >= total:
            break

    if not out:
        out = [query]

    _cache_put(cache_key, query, out)
    return out
