"""Google Maps lead scraper.

Searches Maps via RapidAPI (maps-data.p.rapidapi.com) city-by-city for each
selected state, deduplicates by website domain, scrapes emails from
each business website, and writes a CSV (plus optional XLSX).

The main entry point is `run_scraper(config, progress_callback=None) -> list[dict]`.
It is synchronous on purpose — FastAPI wraps it in asyncio.to_thread().
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable

import requests
from dotenv import load_dotenv
from datetime import timezone

load_dotenv()

# Service module — pure dependency, no circular risk (cloudflare.py imports
# only requests + os). Sits in dashboard/ to match the existing service layout
# (db.py, sheets.py, verify.py).
from dashboard import cloudflare

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CITIES_PATH = PROJECT_ROOT / "us_cities.json"
OUTPUT_DIR = PROJECT_ROOT / "scripts" / "output"

MAPS_API_URL = "https://maps-data.p.rapidapi.com/searchmaps.php"
MAPS_API_HOST = "maps-data.p.rapidapi.com"

EMAIL_RE = re.compile(r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}")
JUNK_EMAIL_KEYWORDS = (
    "noreply", "no-reply", "donotreply", "do-not-reply",
    "example.com", "sentry.io", "wixpress.com", "godaddy.com",
)
JUNK_EMAIL_EXT = (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico")

DEFAULT_CONTACT_PATHS = ("", "/contact", "/contact-us", "/about", "/about-us")
WEB_TIMEOUT = 12
SCRAPE_THREADS = 10
RAPID_SLEEP = 1.0

# Maps API parallelism. Lower defaults are safer for Basic/Pro RapidAPI tiers
# (~5 req/sec). Override per env or per config to tune for Ultra/Mega plans.
MAPS_PARALLELISM = int(os.getenv("MAPS_PARALLELISM", "5"))


class _RateBucket:
    """Token bucket for rate-limiting Maps API calls across worker threads.

    Each call blocks until a token is available. Refill rate is 1 token per
    (1 / rate_per_sec) seconds. Bucket capacity defaults to 1 — strict
    rate limit, no bursting (the API providers tend to penalize bursts).
    """
    def __init__(self, rate_per_sec: float, capacity: float | None = None):
        import threading
        self._lock = threading.Lock()
        self.rate = float(max(rate_per_sec, 0.05))
        self.capacity = float(capacity if capacity is not None else 1)
        self.tokens = self.capacity
        self.last = time.monotonic()

    def take(self) -> None:
        with self._lock:
            now = time.monotonic()
            self.tokens = min(
                self.capacity,
                self.tokens + (now - self.last) * self.rate,
            )
            self.last = now
            if self.tokens >= 1:
                self.tokens -= 1
                return
            wait = (1 - self.tokens) / self.rate
        time.sleep(wait)
        # Recursive — re-enter to consume after waiting
        self.take()


# Global rate bucket used by all _maps_search callers in this process.
_RATE_BUCKET = _RateBucket(rate_per_sec=MAPS_PARALLELISM)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _api_key() -> str:
    key = os.getenv("RAPIDAPI_KEY")
    if not key:
        raise RuntimeError("RAPIDAPI_KEY missing in environment")
    return key


def _load_cities() -> dict[str, list[dict]]:
    if not CITIES_PATH.exists():
        raise FileNotFoundError(
            f"us_cities.json not found at {CITIES_PATH}. "
            f"Run: python scripts/generate_cities.py"
        )
    return json.loads(CITIES_PATH.read_text())


def _domain(url: str) -> str:
    if not url:
        return ""
    s = url.strip().lower()
    s = re.sub(r"^https?://", "", s)
    s = s.split("/")[0]
    if s.startswith("www."):
        s = s[4:]
    return s


def _clean_email(email: str) -> str:
    return email.strip().lower().strip(".,;:'\"<>()[]{}")


def _is_junk_email(email: str) -> bool:
    e = email.lower()
    if any(k in e for k in JUNK_EMAIL_KEYWORDS):
        return True
    if any(e.endswith(ext) for ext in JUNK_EMAIL_EXT):
        return True
    if "@" not in e or "." not in e.split("@")[-1]:
        return True
    return False


def _extract_emails(text: str) -> set[str]:
    found = set()
    for m in EMAIL_RE.findall(text or ""):
        e = _clean_email(m)
        if e and not _is_junk_email(e):
            found.add(e)
    return found


def _fetch(url: str) -> str:
    try:
        resp = requests.get(
            url,
            timeout=WEB_TIMEOUT,
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/120.0.0.0 Safari/537.36"
                )
            },
            allow_redirects=True,
        )
        if resp.status_code >= 400:
            return ""
        return resp.text or ""
    except Exception:
        return ""


def _scrape_emails_for_site(website: str) -> set[str]:
    """Harvest emails from a business website.

    Path A (preferred) — Cloudflare Browser Rendering:
       Calls cloudflare.scrape_url() which tries `/markdown` first (one render),
       and only escalates to `/crawl` (multi-page) when the markdown is thin
       (<250 words — typical of placeholder homepages). Results are SQLite-
       cached for 30 days so repeated runs over the same domain are free.
       Emails are regex'd out of the returned markdown (markdown preserves
       plain-text "mailto:" and contact-section emails).

    Path B (fallback) — raw requests across DEFAULT_CONTACT_PATHS.
       Used only when CF env vars aren't configured.
    """
    if not website:
        return set()
    base = website.rstrip("/")
    if not re.match(r"^https?://", base):
        base = "https://" + base

    if cloudflare.is_configured():
        try:
            # Step 1: cheap single-page /markdown render.
            md = cloudflare.fetch_markdown(base)
            emails = _extract_emails(md.markdown or "")
            if emails:
                return emails
            # Step 2: only escalate to /crawl when no email was found.
            # NOTE: we deliberately don't use cloudflare.scrape_url() here —
            # its `min_words >= 250` gate is tuned for AI-personalization
            # content harvesting (the lead-enrichment use case). For email
            # extraction the right gate is "did we already find an email?".
            crawl = cloudflare.crawl_site(base, limit=5, depth=1)
            return _extract_emails(crawl.markdown or "")
        except Exception:
            # Fall through to raw requests on any CF error.
            pass

    emails: set[str] = set()
    for path in DEFAULT_CONTACT_PATHS:
        emails |= _extract_emails(_fetch(base + path))
        if emails:
            break
    return emails


def _playwright_scrape(website: str) -> set[str]:
    """Headless Chromium fallback. Skipped when Cloudflare is configured
    (CF already does post-JS render — Playwright would be redundant cost).
    """
    if cloudflare.is_configured():
        return set()

    try:
        from playwright.sync_api import sync_playwright  # type: ignore
    except Exception:
        return set()

    if not website:
        return set()
    base = website.rstrip("/")
    if not re.match(r"^https?://", base):
        base = "https://" + base

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            page = browser.new_page()
            page.set_default_timeout(15000)
            page.goto(base, wait_until="domcontentloaded")
            content = page.content()
            browser.close()
            return _extract_emails(content)
    except Exception:
        return set()


# ---------------------------------------------------------------------------
# Maps API
# ---------------------------------------------------------------------------

def _maps_search(query: str, city: dict, limit: int, country: str, zoom: int) -> list[dict]:
    # Block until the global rate bucket has a token. With MAPS_PARALLELISM=5
    # this caps total API throughput at 5 req/sec across all worker threads.
    _RATE_BUCKET.take()

    headers = {
        "X-RapidAPI-Key": _api_key(),
        "X-RapidAPI-Host": MAPS_API_HOST,
    }
    params = {
        "query": query,
        "limit": str(limit),
        "country": country,
        "zoom": str(zoom),
        "lat": str(city["lat"]),
        "lng": str(city["lng"]),
    }
    last_exc = None
    for attempt in range(3):
        try:
            resp = requests.get(MAPS_API_URL, headers=headers, params=params, timeout=30)
            if resp.status_code == 429:
                time.sleep(2 ** attempt)
                continue
            resp.raise_for_status()
            data = resp.json()
            break
        except (requests.ConnectionError, requests.Timeout) as exc:
            last_exc = exc
            time.sleep(1 + attempt)
            continue
        except requests.HTTPError as exc:
            if exc.response is not None and 500 <= exc.response.status_code < 600:
                last_exc = exc
                time.sleep(1 + attempt)
                continue
            print(f"[maps] {city['city']}, {city['state']} — {exc}", file=sys.stderr)
            return []
        except Exception as exc:
            print(f"[maps] {city['city']}, {city['state']} — error: {exc}", file=sys.stderr)
            return []
    else:
        print(f"[maps] {city['city']}, {city['state']} — retries exhausted: {last_exc}",
              file=sys.stderr)
        return []

    results = data.get("data") or data.get("results") or []
    if isinstance(results, dict):
        results = results.get("data") or []
    return results


def _adaptive_collect(
    query: str, city: dict, lat: float, lng: float,
    limit: int, country: str, zoom: int,
    max_depth: int = 2, _depth: int = 0,
) -> list[dict]:
    """Recursive grid subdivision when the API saturates at a (lat,lng).

    Why: the Maps Data API caps each (query, location, zoom) at ~100 results.
    When a city like NYC returns 100, it means we're missing the long tail.
    Splitting the search into 4 quadrants each runs its own independent
    100-result frame — capturing businesses we couldn't see from the centroid.

    Rural towns return <100 so this short-circuits to 1 call (no extra cost).
    Dense metros expand to 1 + 4 + 16 = 21 calls at depth=2 only when
    *every* level keeps saturating.
    """
    point = {"lat": lat, "lng": lng, "city": city["city"], "state": city["state"]}
    results = _maps_search(query, point, limit, country, zoom)

    saturated = len(results) >= int(limit * 0.95)
    if not saturated or _depth >= max_depth:
        return results

    # Offset shrinks by half each level. 0.04 ≈ 2.8 miles at NY's latitude —
    # smaller than Google's effective search radius at zoom 12, so quadrants
    # overlap (good, no coverage gaps).
    offset = 0.04 / (2 ** _depth)
    sub: list[dict] = []
    for dy in (-offset, +offset):
        for dx in (-offset, +offset):
            sub.extend(_adaptive_collect(
                query, city, lat + dy, lng + dx,
                limit, country, zoom, max_depth, _depth + 1,
            ))
    return results + sub


def _normalize_business(raw: dict, query: str, city: dict) -> dict:
    name = raw.get("name") or raw.get("title") or ""
    phone = raw.get("phone_number") or raw.get("phone") or ""
    website = raw.get("website") or raw.get("site") or ""
    rating = raw.get("rating") or raw.get("avg_rating")
    review_count = (
        raw.get("review_count")
        or raw.get("reviews")
        or raw.get("user_ratings_total")
        or 0
    )
    categories = raw.get("categories") or raw.get("types") or []
    if isinstance(categories, list):
        categories = ", ".join(map(str, categories))
    # Google Maps' unique business id — necessary for dedupe across city
    # iterations (the same NYC HVAC contractor shows up in Brooklyn AND
    # Queens API calls). Different API responses use different field names.
    place_id = (
        raw.get("place_id")
        or raw.get("data_id")
        or raw.get("gmid")
        or raw.get("cid")
        or raw.get("id")
        or ""
    )
    address = raw.get("address") or raw.get("full_address") or raw.get("formatted_address") or ""

    return {
        "query": query,
        "name": name,
        "phone": phone,
        "review_count": int(review_count or 0),
        "rating": rating,
        "categories": categories,
        "city": city["city"],
        "state": city["state"],
        "website": website,
        "domain": _domain(website),
        "place_id": str(place_id),
        "address": address,
    }


# ---------------------------------------------------------------------------
# Main scraper
# ---------------------------------------------------------------------------

ProgressCallback = Callable[[dict[str, Any]], None]


def _emit(callback: ProgressCallback | None, **payload: Any) -> None:
    if callback is None:
        return
    try:
        callback(payload)
    except InterruptedError:
        raise
    except Exception as exc:
        print(f"[progress callback error] {exc}", file=sys.stderr)


def run_scraper(
    config: dict,
    progress_callback: ProgressCallback | None = None,
) -> int:
    """Run the full scrape. Returns the number of lead rows written this run
    (leads stream to the Google Sheet + CSV as they're scraped — they are NOT
    accumulated in memory, so peak RAM stays flat regardless of total volume).

    Config keys:
      query, states (list[str]),
      per_city_limit (results per API call, default 30 — API caps around 50),
      max_cities_per_state (cap on cities visited; None = every city in the
        us_cities.json dataset for the state — true "max coverage"),
      country (default us), zoom (default 12),
      min_reviews (default 0), max_reviews (optional),
      list_name (used in CSV filename)

    "limit" is accepted as a legacy alias for per_city_limit.
    """
    query: str = config["query"]
    states: list[str] = list(config.get("states") or [])
    # Per-API-call result limit. The Maps Data API's hard ceiling is ~108
    # (verified live). At 100 the API returns exactly 100; above that it caps.
    # No paid tier raises this — it's a scraping ceiling on the upstream.
    per_city_limit: int = int(
        config.get("per_city_limit") or config.get("limit") or 100
    )
    # None = visit every city in the state (true max coverage).
    raw_max_cities = config.get("max_cities_per_state")
    max_cities_per_state: int | None = (
        int(raw_max_cities) if raw_max_cities not in (None, "", 0) else None
    )
    country: str = (config.get("country") or "us").lower()
    # Multi-dimensional coverage knobs. Each tuple combination of (city, query,
    # zoom) hits Google's per-query-per-spot 100-result frame — so 8 variants
    # × 3 zooms multiplies unique businesses captured by ~5-10×.
    query_variants: list[str] = [
        q for q in (config.get("query_variants") or []) if q
    ] or [query]
    zoom_levels: list[int] = [
        int(z) for z in (config.get("zoom_levels") or []) if str(z).strip()
    ] or [int(config.get("zoom") or 12)]
    # Recursive quadrant subdivision when a search saturates. Costs nothing
    # for sparse cities, ~21 extra calls per saturated dense metro.
    adaptive_grid: bool = bool(config.get("adaptive_grid"))
    # domains_only: skip the per-site email scrape (Phase 2 below) so the run
    # emits one row per business with a blank email — the fast, Apollo-ready
    # "just the URLs/domains" mode. Phase 3 already handles the no-email case.
    domains_only: bool = bool(config.get("domains_only"))
    # category_filter: keep ONLY businesses whose PRIMARY Google category equals
    # this (case-insensitive). A Maps query returns anything *related* — e.g.
    # "environmental site assessment" also pulls geotechnical engineers, general
    # contractors, and labs — so this narrows the output to one exact category.
    # Empty = no filter (every result kept, as before).
    category_filter: str = (config.get("category_filter") or "").strip().lower()
    min_reviews: int = int(config.get("min_reviews") or 0)
    max_reviews: int | None = (
        int(config["max_reviews"]) if config.get("max_reviews") else None
    )
    list_name: str = config.get("list_name") or "leads"

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    csv_path = OUTPUT_DIR / f"{list_name}_{timestamp}.csv"
    _write_csv_header(csv_path)

    # Streaming sheet — the caller (worker / job_queue) can pass a sheet_id
    # via config so that each city's freshly-scraped leads (with emails)
    # append in near-real-time. User can sort/filter/use the sheet while the
    # scrape is still running for hours.
    stream_sheet_id: str = config.get("stream_sheet_id") or ""
    stream_sheet_lock = threading.Lock()  # serialize sheet append API calls

    cities_by_state = _load_cities()
    total_states = len(states)
    # Memory fix: never hold the full lead set in RAM. Each city's rows are
    # streamed straight to the Google Sheet + CSV, so we only keep a running
    # COUNT here (a dict holder so the nested _process_city closure can bump
    # it). Previously this was a list that grew to the whole US (~18 KB/lead)
    # and OOM-killed the 1 GB worker at ~51 k leads.
    all_leads_count = {"n": 0}
    # Dedupe by Google's place_id (the only truly unique key). Falls back to
    # name+phone when place_id is missing. Crucially, businesses *without
    # websites* are NOT dropped — that bug used to silently filter out half
    # the local-business universe.
    seen_keys: set[str] = set()

    # Estimate total requested for the progress bar. Multiply by variants ×
    # zooms × per-city-limit so a multi-variant comprehensive scan reports
    # progress proportional to its true work.
    total_requested = 0
    for s in states:
        n = len(cities_by_state.get(s) or [])
        total_requested += min(n, max_cities_per_state) if max_cities_per_state else n
    total_requested = max(
        total_requested * per_city_limit * len(query_variants) * len(zoom_levels),
        1,
    )

    # Include csv_path in the started event so the caller can recover partial
    # results if cancellation hits before run_scraper returns.
    _emit(progress_callback, phase="started", total_requested=total_requested,
          message=f"Scraping {query} across {total_states} state(s)",
          csv_path=str(csv_path))

    for state_idx, state in enumerate(states):
        state_cities = cities_by_state.get(state) or []
        if not state_cities:
            print(f"[warn] no cities for state {state!r}", file=sys.stderr)
            continue

        cities_to_visit = (
            state_cities[:max_cities_per_state]
            if max_cities_per_state
            else state_cities
        )

        # Resumability — skip cities already scraped in a previous run of this
        # same job. The caller (worker / job_queue) passes already_scraped_keys
        # via config; we treat them as "done" and don't re-visit. This lets a
        # power cut / restart pick up exactly where it left off.
        already_scraped: set[str] = set(config.get("already_scraped_keys") or [])
        if already_scraped:
            cities_to_visit = [
                c for c in cities_to_visit
                if f"{state}|{c['city']}".lower() not in already_scraped
            ]

        _emit(progress_callback, phase="state_active", state=state,
              leads_so_far=all_leads_count["n"], total_requested=total_requested,
              message=f"Starting {state} ({len(cities_to_visit)} cities)")

        # Per-state count only (reset each state) — used for the state_done
        # message. A big state like California (~17 k leads) used to sit in RAM
        # here too; now it's just an integer.
        state_leads_count = {"n": 0}
        state_leads_lock = threading.Lock()
        # Guards the run-wide count increment + CSV append.
        all_leads_lock = threading.Lock()

        def _process_city(city: dict) -> int:
            """Scrape one city — Maps API + email scrape + sheet append, all
            in a single unit. Per-city granularity is what lets the user
            actually USE the Google Sheet while the scrape is still running.
            """
            _emit(progress_callback, phase="city_active", state=state,
                  city_name=city["city"], city_lat=city["lat"], city_lng=city["lng"],
                  leads_so_far=all_leads_count["n"], total_requested=total_requested,
                  message=f"{city['city']}, {state}")

            # --- Phase 1: Maps API ----------------------------------------
            city_leads: list[dict] = []  # ONLY this city's new unique leads
            for q in query_variants:
                for z in zoom_levels:
                    if adaptive_grid:
                        raw_results = _adaptive_collect(
                            q, city, city["lat"], city["lng"],
                            per_city_limit, country, z,
                        )
                    else:
                        raw_results = _maps_search(
                            q, city, per_city_limit, country, z,
                        )
                    for raw in raw_results:
                        lead = _normalize_business(raw, query, city)
                        if lead["review_count"] < min_reviews:
                            continue
                        if max_reviews is not None and lead["review_count"] > max_reviews:
                            continue
                        # Category filter: keep only the exact primary category.
                        if category_filter and (
                            (lead.get("categories") or "").split(",")[0].strip().lower()
                            != category_filter
                        ):
                            continue
                        key = lead.get("place_id") or (
                            f"{lead['name']}|{lead.get('phone','')}|{lead['city']}".lower()
                        )
                        if not key.strip():
                            continue
                        with state_leads_lock:
                            if key in seen_keys:
                                continue
                            seen_keys.add(key)
                            state_leads_count["n"] += 1
                            city_leads.append(lead)

            # --- Phase 2: email scrape for THIS city's new leads ---------
            # Skipped entirely for domains_only jobs — Phase 3 then emits one
            # row per business with a blank email.
            if city_leads and not domains_only:
                with ThreadPoolExecutor(max_workers=4) as email_pool:
                    futures = {
                        email_pool.submit(_scrape_emails_for_site, L["website"]): L
                        for L in city_leads if L.get("website")
                    }
                    for fut in as_completed(futures):
                        L = futures[fut]
                        try:
                            L["_emails"] = fut.result() or set()
                        except Exception:
                            L["_emails"] = set()

            # --- Phase 3: expand emails into rows ------------------------
            expanded: list[dict] = []
            for L in city_leads:
                emails = L.pop("_emails", set())
                if emails:
                    for e in sorted(emails):
                        row = dict(L); row["email"] = e
                        expanded.append(row)
                else:
                    row = dict(L); row["email"] = ""
                    expanded.append(row)

            # --- Phase 4: persist (CSV + streaming sheet) ----------------
            if expanded:
                with all_leads_lock:
                    all_leads_count["n"] += len(expanded)
                    _append_csv(csv_path, expanded)
                if stream_sheet_id:
                    try:
                        with stream_sheet_lock:
                            _streaming_sheet_append(stream_sheet_id, expanded)
                    except Exception as exc:
                        print(f"[sheet append] {city['city']}: {exc}", file=sys.stderr)

            _emit(progress_callback, phase="city_done", state=state,
                  city_name=city["city"], city_lat=city["lat"], city_lng=city["lng"],
                  leads_so_far=all_leads_count["n"], total_requested=total_requested,
                  message=f"{city['city']}, {state} — +{len(city_leads)} ({all_leads_count['n']} total)")
            return len(city_leads)

        with ThreadPoolExecutor(max_workers=MAPS_PARALLELISM) as city_pool:
            futures = [city_pool.submit(_process_city, c) for c in cities_to_visit]
            for fut in as_completed(futures):
                try:
                    fut.result()
                except InterruptedError:
                    for f in futures:
                        f.cancel()
                    raise
                except Exception as exc:
                    print(f"[city] worker error: {exc}", file=sys.stderr)

        # Email scrape, CSV append, and streaming-sheet write now happen
        # INSIDE _process_city so each city flows independently. That makes
        # the sheet usable in near-real-time and lets the user enrich via
        # Apollo / their own tools on whatever batch has arrived so far.

        _emit(progress_callback, phase="state_done", state=state,
              leads_so_far=all_leads_count["n"], total_requested=total_requested,
              message=f"{state} done — {state_leads_count['n']} leads from this state")

    # No final XLSX. Building pd.DataFrame(all_leads) here used to materialize
    # the ENTIRE result set in RAM a second time at the finish line — a
    # guaranteed OOM at scale. The deliverables are the streamed Google Sheet
    # plus the incrementally-written CSV (csv_path); an .xlsx can be generated
    # offline from the CSV if ever needed.

    _emit(progress_callback, phase="done", leads_so_far=all_leads_count["n"],
          total_requested=total_requested,
          message=f"Done — {all_leads_count['n']} leads", csv_path=str(csv_path))

    return all_leads_count["n"]


CSV_COLUMNS = [
    "query", "name", "phone", "address", "review_count", "rating", "categories",
    "city", "state", "website", "domain", "email", "place_id",
]


def _streaming_sheet_append(sheet_id: str, rows: list[dict]) -> None:
    """Append expanded rows to a Google Sheet for live viewing. Imports inside
    function to avoid a hard dependency cycle (scripts/scraper.py is also
    used as a standalone CLI without the dashboard).
    """
    if not sheet_id or not rows:
        return
    from dashboard import sheets as _sheets_mod
    _sheets_mod.append_rows(sheet_id, rows, CSV_COLUMNS)


def _write_csv_header(path: Path) -> None:
    """Write header once at scrape start. Subsequent state batches append."""
    with open(path, "w", newline="", encoding="utf-8") as f:
        csv.DictWriter(f, fieldnames=CSV_COLUMNS, extrasaction="ignore").writeheader()


def _append_csv(path: Path, rows: Iterable[dict]) -> None:
    """Append a state's expanded rows. Caller guarantees header exists."""
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        for row in rows:
            writer.writerow(row)


def _write_csv(path: Path, rows: Iterable[dict]) -> None:
    """Full rewrite — kept for compatibility with any external callers."""
    _write_csv_header(path)
    _append_csv(path, rows)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _interactive() -> dict:
    print("Interactive mode — leave blank for defaults.\n")
    query = input("Search query (e.g. dentists): ").strip()
    states_raw = input("States (comma-separated, e.g. Florida,Texas): ").strip()
    limit = input("Limit per state [100]: ").strip() or "100"
    zoom = input("Zoom [12]: ").strip() or "12"
    min_reviews = input("Min reviews [0]: ").strip() or "0"
    list_name = input("List name [leads]: ").strip() or "leads"
    return {
        "query": query,
        "states": [s.strip() for s in states_raw.split(",") if s.strip()],
        "limit": int(limit),
        "zoom": int(zoom),
        "min_reviews": int(min_reviews),
        "list_name": list_name,
        "country": "us",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Google Maps lead scraper")
    parser.add_argument("--interactive", action="store_true")
    parser.add_argument("--query")
    parser.add_argument("--states", help="comma-separated list of state names")
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--country", default="us")
    parser.add_argument("--zoom", type=int, default=12)
    parser.add_argument("--min-reviews", type=int, default=0)
    parser.add_argument("--max-reviews", type=int)
    parser.add_argument("--list-name", default="leads")
    args = parser.parse_args()

    if args.interactive or not args.query:
        config = _interactive()
    else:
        config = {
            "query": args.query,
            "states": [s.strip() for s in (args.states or "").split(",") if s.strip()],
            "limit": args.limit,
            "country": args.country,
            "zoom": args.zoom,
            "min_reviews": args.min_reviews,
            "max_reviews": args.max_reviews,
            "list_name": args.list_name,
        }

    if not config["query"] or not config["states"]:
        print("query and states are required", file=sys.stderr)
        return 1

    def cb(event: dict) -> None:
        phase = event.get("phase")
        msg = event.get("message", "")
        print(f"[{phase}] {msg}")

    leads_count = run_scraper(config, progress_callback=cb)
    print(f"\nTotal leads: {leads_count}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
