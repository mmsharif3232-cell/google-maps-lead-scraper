"""Refresh the Google My Business categories list.

Writes dashboard/static/gmb_categories.json from the manchumahara gist
(currently the most maintained public list at ~4000 categories).

If a fresher source appears, swap the URL — schema is just a JSON array
of strings, which the dashboard's datalist consumes as-is.

Usage:  python scripts/generate_categories.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import requests

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT = PROJECT_ROOT / "dashboard" / "static" / "gmb_categories.json"

SOURCE_URL = (
    "https://gist.githubusercontent.com/manchumahara/"
    "dc88a6b9b157ada5f02cb8408653b80f/raw"
)


def main() -> int:
    print(f"Fetching {SOURCE_URL}")
    resp = requests.get(SOURCE_URL, timeout=30)
    resp.raise_for_status()
    cats = resp.json()
    if not isinstance(cats, list) or not all(isinstance(c, str) for c in cats):
        print("Unexpected schema — expected a flat JSON array of strings.",
              file=sys.stderr)
        return 1

    # Dedupe + sort for predictable rendering in the datalist.
    cats = sorted({c.strip() for c in cats if c.strip()})

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(cats, indent=2))
    print(f"Wrote {OUTPUT} — {len(cats)} unique categories")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
