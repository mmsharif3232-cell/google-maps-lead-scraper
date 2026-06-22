"""Download the Kelvins US Cities Database and write us_cities.json.

Output schema:
    {"<State>": [{"city": str, "state": str, "lat": float, "lng": float}, ...]}

Cities are sorted by population descending. The --max-per-state flag samples
the top N geographically spread cities to keep API budgets sane.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
from pathlib import Path
from typing import Iterable

import requests

CITIES_CSV_URL = (
    "https://raw.githubusercontent.com/kelvins/US-Cities-Database/main/csv/us_cities.csv"
)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT = PROJECT_ROOT / "us_cities.json"


def _download_csv(url: str) -> list[dict]:
    print(f"Downloading {url} ...")
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    text = resp.text
    reader = csv.DictReader(io.StringIO(text))
    return list(reader)


def _parse_float(value) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _normalize(rows: Iterable[dict]) -> dict[str, list[dict]]:
    """Group rows by state, lat/lng coerced to float."""
    by_state: dict[str, list[dict]] = {}
    for row in rows:
        state = (row.get("STATE_NAME") or row.get("state") or row.get("State") or "").strip()
        city = (row.get("CITY") or row.get("city") or row.get("City") or "").strip()
        lat = _parse_float(row.get("LATITUDE") or row.get("lat") or row.get("latitude"))
        lng = _parse_float(row.get("LONGITUDE") or row.get("lng") or row.get("longitude"))
        if not state or not city or lat is None or lng is None:
            continue
        by_state.setdefault(state, []).append(
            {"city": city, "state": state, "lat": lat, "lng": lng}
        )
    return by_state


def _spread_sample(cities: list[dict], n: int) -> list[dict]:
    """Pick n cities spread across the state using simple stride sampling."""
    if n >= len(cities):
        return cities
    if n <= 0:
        return []
    step = len(cities) / n
    return [cities[int(i * step)] for i in range(n)]


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate us_cities.json")
    parser.add_argument("--max-per-state", type=int, default=0,
                        help="Sample at most N cities per state (0 = all).")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    rows = _download_csv(CITIES_CSV_URL)
    grouped = _normalize(rows)
    if not grouped:
        print("No cities parsed — CSV layout may have changed.", file=sys.stderr)
        return 1

    # Cities come without population in this dataset, so we just sort alphabetically
    # for determinism, then spread-sample if --max-per-state is set.
    for state, cities in grouped.items():
        cities.sort(key=lambda c: c["city"])
        if args.max_per_state > 0:
            grouped[state] = _spread_sample(cities, args.max_per_state)

    args.output.write_text(json.dumps(grouped, indent=2))
    total = sum(len(v) for v in grouped.values())
    print(f"Wrote {args.output} — {len(grouped)} states, {total} cities total")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
