"""Async job orchestration for the in-process FastAPI runner.

Bridges the synchronous scraper to FastAPI's async event loop via
asyncio.to_thread(). Job cancellation is cooperative: dashboard sets
status='cancelling' in the DB, and the progress callback raises
InterruptedError, which we catch to export partial results.
"""
from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from typing import Any, Optional

from dashboard import db, sheets
from scripts.scraper import run_scraper

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CLIENTS_PATH = PROJECT_ROOT / "dashboard" / "clients.json"

_CLIENTS: list[dict] = []
# Semaphore (not Lock) so the dashboard runner can process multiple jobs at
# once. The DB's FOR UPDATE SKIP LOCKED still guarantees each job is claimed
# by exactly one runner; the semaphore just caps how many run concurrently
# in this single process to keep CPU + RAM bounded.
_MAX_CONCURRENT_JOBS = int(os.getenv("DASHBOARD_MAX_CONCURRENT_JOBS", "3"))
_run_sem = asyncio.Semaphore(_MAX_CONCURRENT_JOBS)

# Pub/sub for SSE
_subscribers: dict[str, list[asyncio.Queue]] = {}
progress_cache: dict[str, dict] = {}


# ---------------------------------------------------------------------------
# Client config
# ---------------------------------------------------------------------------

def load_clients() -> list[dict]:
    global _CLIENTS
    if CLIENTS_PATH.exists():
        _CLIENTS = json.loads(CLIENTS_PATH.read_text())
    else:
        _CLIENTS = [{
            "id": "default", "name": "Default",
            "drive_folder_name": "Lead Scraper Leads",
            "filtered_drive_folder_name": "Lead Scraper Filtered Leads",
        }]
    return _CLIENTS


def get_clients() -> list[dict]:
    if not _CLIENTS:
        load_clients()
    return _CLIENTS


def get_client(client_id: str) -> Optional[dict]:
    for c in get_clients():
        if c.get("id") == client_id:
            return c
    return None


# ---------------------------------------------------------------------------
# Pub/sub
# ---------------------------------------------------------------------------

def subscribe(job_id: str) -> asyncio.Queue:
    q: asyncio.Queue = asyncio.Queue()
    _subscribers.setdefault(job_id, []).append(q)
    cached = progress_cache.get(job_id)
    if cached:
        q.put_nowait(cached)
    return q


def unsubscribe(job_id: str, q: asyncio.Queue) -> None:
    subs = _subscribers.get(job_id) or []
    if q in subs:
        subs.remove(q)
    if not subs and job_id in _subscribers:
        _subscribers.pop(job_id, None)


def _publish(job_id: str, event: dict) -> None:
    progress_cache[job_id] = event
    for q in list(_subscribers.get(job_id) or []):
        try:
            q.put_nowait(event)
        except Exception:
            pass


def _cleanup_job_subscribers(job_id: str) -> None:
    """Drop progress_cache + _subscribers entries for a finished job. Without
    this, a long-lived dashboard process accumulates one cache entry and one
    subscriber list per job ever processed.
    """
    progress_cache.pop(job_id, None)
    _subscribers.pop(job_id, None)


# ---------------------------------------------------------------------------
# Enqueue + run
# ---------------------------------------------------------------------------

async def enqueue_job(job_data: dict) -> dict:
    job = await db.create_job(job_data)
    # A 'pending' job (member request awaiting approval) must NOT run yet —
    # only kick the runner once the job is actually queued.
    if job.get("status") == "queued":
        asyncio.create_task(_try_run_next())
    return job


async def approve_job(job_id: str, approver_email: str) -> dict:
    """Admin approves a pending job: flip it to 'queued', stamp the approver,
    NOTIFY the standalone worker, and kick the in-process runner."""
    job = await db.get_job(job_id)
    if not job:
        return {"ok": False, "error": "not found"}
    if job.get("status") != "pending":
        return {"ok": False, "error": "not pending"}
    await db.update_job(job_id, status="queued", approved_by=approver_email)
    try:
        await asyncio.to_thread(db.notify_job_created)
    except Exception:
        pass
    asyncio.create_task(_try_run_next())
    return {"ok": True}


async def reject_job(job_id: str, approver_email: str) -> dict:
    """Admin rejects a pending job: mark it 'rejected' so it never runs."""
    job = await db.get_job(job_id)
    if not job:
        return {"ok": False, "error": "not found"}
    if job.get("status") != "pending":
        return {"ok": False, "error": "not pending"}
    await db.update_job(
        job_id, status="rejected", approved_by=approver_email,
        completed_at=_now_sql(),
    )
    return {"ok": True}


async def pause_job(job_id: str) -> dict:
    """Pause a job so it stops but stays resumable (keeps all scraped cities).

    A running job is flipped to 'pausing'; the worker/runner sees it on its next
    status check (<=3s), stops gracefully, and marks it 'paused'. A job still
    'queued' (not yet started) is parked at 'paused' directly so no executor
    claims it.
    """
    job = await db.get_job(job_id)
    if not job:
        return {"ok": False, "error": "not found"}
    st = job.get("status")
    if st == "running":
        await db.update_job(job_id, status="pausing")
        return {"ok": True}
    if st in ("queued", "pending"):
        await db.update_job(job_id, status="paused")
        return {"ok": True}
    return {"ok": False, "error": f"cannot pause a {st} job"}


async def resume_job(job_id: str) -> dict:
    """Resume a paused job: flip to 'queued' and nudge an executor. It picks up
    from the DB's scraped_cities, skipping everything already done."""
    job = await db.get_job(job_id)
    if not job:
        return {"ok": False, "error": "not found"}
    if job.get("status") != "paused":
        return {"ok": False, "error": "not paused"}
    await db.update_job(job_id, status="queued", error_message=None)
    await asyncio.to_thread(db.notify_job_created)
    asyncio.create_task(_try_run_next())
    return {"ok": True}


async def _try_run_next() -> None:
    """Claim the next queued job and run it under the concurrency semaphore.

    Spawns one task per claim, so up to _MAX_CONCURRENT_JOBS jobs run in
    parallel. The semaphore is held for the duration of the actual scrape;
    additional enqueue_job calls land more tasks here, each acquiring the
    semaphore when capacity frees up.
    """
    async with _run_sem:
        claim = await asyncio.to_thread(db.sync_claim_next_job)
        if not claim:
            return
        await _run_job(claim)
        # After finishing, see if more queued jobs are waiting and chain into
        # a follow-up. This keeps the queue draining without needing a
        # standalone scheduler loop.
        asyncio.create_task(_try_run_next())


async def _run_job(job: dict) -> None:
    job_id = job["id"]
    client = get_client(job.get("client_id") or "default") or {}
    _publish(job_id, {"phase": "started", "message": "Job started"})

    scraped_cities: list[dict] = []
    # Captured from the scraper's "started" event so we can recover partial
    # results on cancellation. Worker also stores it in jobs.csv_path so the
    # user can find the file even if export to Sheets fails too.
    csv_path_holder: dict[str, str] = {"path": ""}

    # Cache the cancellation-status check. The callback fires hundreds-to-
    # thousands of times per long scan; hitting the DB on every fire was
    # 30K+ wasted round-trips on a 10K-lead job. Re-check at most every 3s.
    _status_cache = {"value": None, "ts": 0.0}
    _write_cache = {"ts": 0.0}
    TERMINAL_PHASES = ("state_done", "done", "error", "cancelled")
    # On resume, leads_so_far counts only this run's leads (already-scraped
    # cities are skipped), so seed a baseline from the sheet to keep the DB
    # lead_count cumulative across resumes — see worker.py for the full note.
    _baseline = {"n": 0}

    def progress_callback(event: dict[str, Any]) -> None:
        if event.get("phase") == "started" and event.get("csv_path"):
            csv_path_holder["path"] = event["csv_path"]
            try:
                db.sync_update_job(job_id, csv_path=event["csv_path"])
            except Exception:
                pass
        now = time.monotonic()
        if now - _status_cache["ts"] > 3.0:
            try:
                _status_cache["value"] = db.sync_check_job_status(job_id)
            except Exception:
                pass  # transient DB hiccup — keep last value
            _status_cache["ts"] = now
        if _status_cache["value"] in ("cancelling", "pausing"):
            raise InterruptedError("Job stopped")

        phase = event.get("phase")
        leads_so_far = int(event.get("leads_so_far") or 0)
        total_requested = max(int(event.get("total_requested") or 1), 1)
        progress = min(int(100 * leads_so_far / total_requested), 99)

        if phase == "city_done" and event.get("city_name"):
            scraped_cities.append({
                "city": event["city_name"],
                "state": event.get("state"),
                "lat": event.get("city_lat"),
                "lng": event.get("city_lng"),
            })

        # Throttle DB writes: max one every 5s + always on terminal events
        should_write = (now - _write_cache["ts"] > 5.0) or phase in TERMINAL_PHASES
        if should_write:
            try:
                db.sync_update_job(
                    job_id,
                    progress=progress,
                    lead_count=_baseline["n"] + leads_so_far,
                    scraped_cities=scraped_cities,
                )
                _write_cache["ts"] = now
            except Exception:
                pass

        _publish(job_id, event)

    # Resumability — if the job was previously running and got interrupted,
    # the DB's scraped_cities list tells us which (state|city) tuples were
    # already done. The scraper skips them. Also seed scraped_cities so the
    # progress map keeps showing them as already-scraped.
    prior_cities = _coerce_list(job.get("scraped_cities")) or []
    scraped_cities.extend(prior_cities)
    already_scraped_keys = [
        f"{c.get('state')}|{c.get('city')}".lower()
        for c in prior_cities if c.get('state') and c.get('city')
    ]
    if already_scraped_keys:
        _publish(job_id, {"phase": "started",
                          "message": f"Resuming — {len(already_scraped_keys)} cities already done"})

    # Streaming sheet — create empty + header so user can open it
    # immediately and watch rows append city-by-city.
    stream_sheet_id = job.get("sheet_id") or ""
    if not stream_sheet_id:
        try:
            folder_name = client.get("drive_folder_name") or "Lead Scraper Leads"
            folder_id = await asyncio.to_thread(sheets.get_or_create_folder, folder_name)
            title = f"{job['query']} — {time.strftime('%Y-%m-%d %H:%M')}"
            sheet_url, stream_sheet_id = await asyncio.to_thread(
                sheets.create_streaming_sheet, title, folder_id,
                ["query", "name", "phone", "address", "review_count", "rating",
                 "categories", "city", "state", "website", "domain", "email",
                 "place_id"],
            )
            await db.update_job(job_id, sheet_url=sheet_url, sheet_id=stream_sheet_id)
            _publish(job_id, {"phase": "started",
                              "message": f"Streaming sheet ready"})
        except Exception as exc:
            _publish(job_id, {"phase": "warning",
                              "message": f"Sheet setup: {exc}"})
            stream_sheet_id = ""

    # Seed cumulative lead_count baseline from the sheet on resume (see worker.py).
    if already_scraped_keys and stream_sheet_id:
        try:
            _stats = await asyncio.to_thread(sheets.count_sheet_stats, stream_sheet_id)
            _baseline["n"] = _stats.get("leads", 0)
        except Exception:
            pass

    config = {
        "query": job["query"],
        "states": _coerce_list(job.get("states")),
        "per_city_limit": int(job.get("limit_per_state") or 100),
        "max_cities_per_state": job.get("max_cities_per_state"),
        "country": job.get("country") or "us",
        "zoom": int(job.get("zoom") or 12),
        "min_reviews": int(job.get("min_reviews") or 0),
        "max_reviews": job.get("max_reviews"),
        "list_name": job.get("list_name") or "leads",
        "query_variants": _coerce_list(job.get("query_variants")),
        "zoom_levels": _coerce_list(job.get("zoom_levels")),
        "adaptive_grid": bool(job.get("adaptive_grid")),
        "domains_only": bool(job.get("domains_only")),
        "category_filter": job.get("category_filter"),
        "already_scraped_keys": already_scraped_keys,
        "stream_sheet_id": stream_sheet_id,
    }

    try:
        leads_count = await asyncio.to_thread(run_scraper, config, progress_callback)
    except InterruptedError:
        # Pause or cancel? Re-read the status the user set.
        stop_status = await asyncio.to_thread(db.sync_check_job_status, job_id)
        if stop_status == "pausing":
            await db.update_job(job_id, status="paused", scraped_cities=scraped_cities)
            _publish(job_id, {"phase": "paused",
                              "message": "Paused — resume anytime to continue"})
            _cleanup_job_subscribers(job_id)
        else:
            await _finalize_cancelled(
                job_id, client, config, scraped_cities, csv_path_holder["path"],
                _baseline["n"],
            )
        return
    except Exception as exc:
        await db.update_job(
            job_id, status="failed", error_message=str(exc),
            completed_at=_now_sql(),
        )
        _publish(job_id, {"phase": "error", "message": str(exc)})
        _cleanup_job_subscribers(job_id)
        return

    # Streaming sheet was populated city-by-city. No final export needed.
    await db.update_job(
        job_id, status="completed", progress=100,
        lead_count=_baseline["n"] + leads_count,
        scraped_cities=scraped_cities, completed_at=_now_sql(),
    )
    _publish(job_id, {"phase": "done",
                      "message": f"Done — {_baseline['n'] + leads_count} leads",
                      "lead_count": _baseline["n"] + leads_count})
    _cleanup_job_subscribers(job_id)


async def _finalize_cancelled(job_id, client, config, scraped_cities, csv_path,
                              baseline=0) -> None:
    """A cancelled job — recover partial leads from the incremental CSV and
    export them so the work isn't entirely lost."""
    sheet_url, sheet_id, lead_count = "", "", 0
    if csv_path:
        try:
            import csv as _csv
            partial: list[dict] = []
            with open(csv_path, encoding="utf-8") as f:
                partial = list(_csv.DictReader(f))
            lead_count = len(partial)
            if partial:
                folder_name = (client or {}).get("drive_folder_name") or "Lead Scraper Leads"
                folder_id = await asyncio.to_thread(sheets.get_or_create_folder, folder_name)
                title = f"{config['query']} — [cancelled] — {time.strftime('%Y-%m-%d %H:%M')}"
                sheet_url, sheet_id = await asyncio.to_thread(
                    sheets.export_to_sheet, partial, title, folder_id,
                )
        except Exception as exc:
            _publish(job_id, {"phase": "warning",
                              "message": f"Partial export failed: {exc}"})
    try:
        await db.update_job(
            job_id, status="cancelled", scraped_cities=scraped_cities,
            lead_count=baseline + lead_count, sheet_url=sheet_url, sheet_id=sheet_id,
            completed_at=_now_sql(),
        )
    finally:
        _publish(job_id, {"phase": "cancelled",
                          "message": f"Cancelled — {lead_count} partial leads saved"})
        _cleanup_job_subscribers(job_id)


async def cancel_job(job_id: str) -> dict:
    job = await db.get_job(job_id)
    if not job:
        return {"ok": False, "error": "not found"}
    status = job.get("status")
    if status == "queued":
        await db.update_job(job_id, status="cancelled", completed_at=_now_sql())
    elif status == "running":
        await db.update_job(job_id, status="cancelling")
    return {"ok": True}


def _coerce_list(val) -> list:
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        try:
            return json.loads(val)
        except Exception:
            return []
    return []


def _now_sql() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()
