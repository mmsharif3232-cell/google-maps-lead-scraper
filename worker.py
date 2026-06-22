"""Standalone polling worker.

Runs on a VPS as a systemd service. Picks up queued jobs from Neon
via FOR UPDATE SKIP LOCKED and processes them. Wakes up on LISTEN/NOTIFY
(or falls back to polling every 30s).
"""
from __future__ import annotations

import argparse
import json
import os
import select
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

load_dotenv()

from dashboard import db, sheets  # noqa: E402
from scripts.scraper import run_scraper  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parent
CLIENTS_PATH = PROJECT_ROOT / "dashboard" / "clients.json"

# Shared state — set when a job starts processing, cleared when it ends.
# The SIGTERM handler reads this to unclaim the in-flight job on shutdown
# so it doesn't sit in "running" forever after a restart.
_CURRENT_JOB_ID: dict[str, Any] = {"id": None}


def _load_clients() -> list[dict]:
    if CLIENTS_PATH.exists():
        return json.loads(CLIENTS_PATH.read_text())
    return [{
        "id": "default", "name": "Default",
        "drive_folder_name": "Lead Scraper Leads",
        "filtered_drive_folder_name": "Lead Scraper Filtered Leads",
    }]


def _get_client(clients: list[dict], client_id: str) -> dict:
    for c in clients:
        if c.get("id") == client_id:
            return c
    return clients[0] if clients else {}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _coerce_list(val) -> list:
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        try:
            return json.loads(val)
        except Exception:
            return []
    return []


def _wait_for_notification(conn, timeout: int = 30) -> bool:
    """Block until a NOTIFY arrives or timeout. Pings every 1s for keepalive."""
    try:
        sock = conn._usock  # pg8000 internal socket
    except AttributeError:
        time.sleep(timeout)
        return False

    deadline = time.time() + timeout
    while time.time() < deadline:
        remaining = max(0.05, min(1.0, deadline - time.time()))
        try:
            r, _, _ = select.select([sock], [], [], remaining)
        except Exception:
            return False
        if r:
            try:
                # Drain notifications via a no-op query
                cur = conn.cursor()
                cur.execute("SELECT 1")
                cur.fetchall()
            except Exception:
                return True
            return True
        # 1s keepalive
        try:
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchall()
        except Exception:
            return False
    return False


def process_job(job: dict, clients: list[dict]) -> None:
    job_id = job["id"]
    print(f"[*] Processing job {job_id} — {job.get('query')}")
    _CURRENT_JOB_ID["id"] = job_id  # for SIGTERM handler

    # Instant pause/cancel watchdog. The scraper only checks job status at
    # per-city checkpoints, which can be tens of seconds apart during slow
    # email-enrichment batches — so a Pause click could sit unhandled. This
    # daemon thread polls the status every ~2s independently; on Pause/Stop it
    # sets the paused/cancelled status and hard-exits (Railway restarts the
    # worker — the streaming sheet already holds every scraped lead, and
    # resumability handles the rest). Self-stops when the job ends, so it never
    # leaks across jobs.
    def _stop_watchdog() -> None:
        while _CURRENT_JOB_ID.get("id") == job_id:
            time.sleep(2.0)
            if _CURRENT_JOB_ID.get("id") != job_id:
                return
            try:
                st = db.sync_check_job_status(job_id)
            except Exception:
                continue
            if st == "pausing":
                try:
                    db.sync_update_job(job_id, status="paused")
                except Exception:
                    pass
                print(f"[*] Job {job_id} paused (instant) — resumable", file=sys.stderr)
                os._exit(0)
            if st == "cancelling":
                try:
                    db.sync_update_job(job_id, status="cancelled", completed_at=_now_iso())
                except Exception:
                    pass
                print(f"[*] Job {job_id} cancelled (instant)", file=sys.stderr)
                os._exit(0)
    threading.Thread(target=_stop_watchdog, daemon=True).start()

    client = _get_client(clients, job.get("client_id") or "default")
    scraped_cities: list[dict] = []
    csv_path_holder = {"path": ""}

    # Cache cancellation lookups + throttle DB writes. Without throttling,
    # the worker would issue 10+ writes/sec to Supabase Tokyo (500ms RTT
    # from Pakistan) and instantly back-pressure itself. We flush at most
    # every 5 seconds + always on terminal phases.
    _status_cache = {"value": None, "ts": 0.0}
    _write_cache = {"ts": 0.0}
    TERMINAL_PHASES = ("state_done", "done", "error", "cancelled")
    # On resume the scraper's leads_so_far counts ONLY this run's leads (it
    # skips already-scraped cities), so without a baseline the history list
    # shows just post-resume leads while the sheet holds the true cumulative
    # total. Seed this from the sheet at startup to keep lead_count cumulative.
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
                pass
            _status_cache["ts"] = now
        if _status_cache["value"] in ("cancelling", "pausing"):
            # Same graceful-stop path for both; process_job re-reads the status
            # to decide whether to finalize as 'cancelled' or hold as 'paused'.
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

        # Throttle: only write to DB every 5s, plus always on terminal events
        # so the UI sees the final state immediately. Worst case data loss on
        # crash: 5 seconds of scraped_cities — re-scraped on resume anyway.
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
            except Exception as exc:
                print(f"[warn] update_job: {exc}", file=sys.stderr)

        if phase in ("state_done", "done", "error"):
            print(f"  [{phase}] {event.get('message', '')}")

    # Resumability — seed scraped_cities from DB so we both skip already-done
    # cities AND keep them on the map. Survives power cuts / worker restarts.
    prior_cities = _coerce_list(job.get("scraped_cities")) or []
    scraped_cities.extend(prior_cities)
    already_scraped_keys = [
        f"{c.get('state')}|{c.get('city')}".lower()
        for c in prior_cities if c.get('state') and c.get('city')
    ]
    if already_scraped_keys:
        print(f"[*] Resuming — {len(already_scraped_keys)} cities already done")

    # Streaming sheet — create now (empty + header) so the user can open it
    # the moment the scrape starts and watch rows append city-by-city. If the
    # job is being resumed, reuse the existing sheet_id rather than spawning
    # a second sheet.
    stream_sheet_id = job.get("sheet_id") or ""
    if not stream_sheet_id:
        try:
            folder_name = client.get("drive_folder_name") or "Lead Scraper Leads"
            folder_id = sheets.get_or_create_folder(folder_name)
            title = f"{job['query']} — {time.strftime('%Y-%m-%d %H:%M')}"
            sheet_url, stream_sheet_id = sheets.create_streaming_sheet(
                title, folder_id,
                ["query", "name", "phone", "address", "review_count", "rating",
                 "categories", "city", "state", "website", "domain", "email",
                 "place_id"],
            )
            db.sync_update_job(job_id, sheet_url=sheet_url, sheet_id=stream_sheet_id)
            print(f"[OK] Streaming sheet ready: {sheet_url}")
        except Exception as exc:
            print(f"[warn] streaming sheet setup failed: {exc}", file=sys.stderr)
            stream_sheet_id = ""

    # Seed the cumulative lead_count baseline from the sheet on resume so the
    # history list shows the true total, not just leads scraped since resume.
    if already_scraped_keys and stream_sheet_id:
        try:
            _baseline["n"] = sheets.count_sheet_stats(stream_sheet_id).get("leads", 0)
            print(f"[*] Resume baseline — {_baseline['n']} leads already in sheet")
        except Exception as exc:
            print(f"[warn] resume baseline read failed: {exc}", file=sys.stderr)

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
        leads_count = run_scraper(config, progress_callback=progress_callback)
    except InterruptedError:
        # Was this a pause or a cancel? Re-read the status the user set.
        try:
            stop_status = db.sync_check_job_status(job_id)
        except Exception:
            stop_status = "cancelling"
        if stop_status == "pausing":
            # Hold in a resumable state — the streaming sheet already has every
            # scraped city, so just persist progress and mark 'paused'. A later
            # resume flips it to 'queued' and continues from scraped_cities.
            db.sync_update_job(job_id, status="paused", scraped_cities=scraped_cities)
            print(f"[*] Job {job_id} paused — {len(scraped_cities)} cities done, resumable")
        else:
            _finalize_cancelled_sync(
                job_id, client, config, scraped_cities, csv_path_holder["path"],
                _baseline["n"],
            )
            print(f"[*] Job {job_id} cancelled")
        _CURRENT_JOB_ID["id"] = None
        return
    except Exception as exc:
        db.sync_update_job(
            job_id, status="failed", error_message=str(exc),
            completed_at=_now_iso(),
        )
        print(f"[ERR] Job {job_id} failed: {exc}", file=sys.stderr)
        _CURRENT_JOB_ID["id"] = None
        return

    # With streaming, the sheet was being populated city-by-city throughout
    # the run. No final export needed — sheet_url + sheet_id are already
    # saved to DB from the create_streaming_sheet step.
    db.sync_update_job(
        job_id, status="completed", progress=100,
        lead_count=_baseline["n"] + leads_count,
        scraped_cities=scraped_cities, completed_at=_now_iso(),
    )
    print(f"[OK] Job {job_id} done — {leads_count} leads (streamed to sheet during scrape)")
    _CURRENT_JOB_ID["id"] = None


def _finalize_cancelled_sync(job_id, client, config, scraped_cities, csv_path,
                             baseline=0):
    """A cancelled job. The streaming sheet was being populated all along,
    so it already contains every city we managed to scrape before cancel.
    Just count the partial CSV for accuracy and update the job status.
    """
    lead_count = 0
    if csv_path:
        try:
            import csv as _csv
            with open(csv_path, encoding="utf-8") as f:
                lead_count = sum(1 for _ in _csv.DictReader(f))
        except Exception:
            pass
    db.sync_update_job(
        job_id, status="cancelled", scraped_cities=scraped_cities,
        lead_count=baseline + lead_count, completed_at=_now_iso(),
    )


def _install_sigterm_handler() -> None:
    """Catch SIGTERM (systemd stop, docker stop, etc.) — flip the current
    in-flight job back to 'queued' so the next worker startup picks it up.
    Without this, a restart leaves the job stuck in 'running' forever.
    """
    import signal

    def _handler(signum, _frame):
        jid = _CURRENT_JOB_ID.get("id")
        if jid:
            try:
                # Preserve a pause across the restart — don't bounce a job the
                # user is pausing back to 'queued' (which would auto-resume it).
                cur = db.sync_check_job_status(jid)
                new_status = "paused" if cur in ("pausing", "paused") else "queued"
                db.sync_update_job(jid, status=new_status, error_message=None)
                print(f"[*] SIGTERM — set job {jid} to {new_status}", file=sys.stderr)
            except Exception as exc:
                print(f"[!] SIGTERM unclaim failed: {exc}", file=sys.stderr)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _handler)
    # Also handle Ctrl+C gracefully when running interactively.
    signal.signal(signal.SIGINT, _handler)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true",
                        help="Process one job and exit (for cron/webhook).")
    args = parser.parse_args()

    _install_sigterm_handler()
    db.sync_init_db()
    print("[OK] Database connected.")

    # Crash recovery: a job left in 'running' by an instance that died WITHOUT
    # a graceful SIGTERM (OOM = SIGKILL, power cut) is orphaned — its unclaim
    # handler never ran, so no executor owns it. Requeue any whose heartbeat is
    # stale so the claim loop below resumes it from the DB's scraped_cities.
    try:
        recovered = db.sync_requeue_stale_running()
        if recovered:
            print(f"[*] Recovered {recovered} orphaned job(s) from a prior crash — requeued to resume.")
    except Exception as exc:
        print(f"[warn] stale-job recovery sweep: {exc}", file=sys.stderr)

    try:
        sheets._get_credentials()
        print("[OK] Google credentials ready.")
    except Exception as exc:
        print(f"[warn] Google creds not ready: {exc}", file=sys.stderr)

    clients = _load_clients()

    if args.once:
        job = db.sync_claim_next_job()
        if job:
            process_job(job, clients)
        return 0

    listener_conn = None
    try:
        listener_conn = db.sync_create_listener_conn()
        print("[*] LISTEN/NOTIFY active.")
    except Exception as exc:
        print(f"[warn] LISTEN/NOTIFY unavailable, falling back to polling: {exc}")

    print("[*] Listening for jobs...")

    while True:
        try:
            job = db.sync_claim_next_job()
        except Exception as exc:
            print(f"[err] claim: {exc}", file=sys.stderr)
            time.sleep(10)
            continue

        if job:
            try:
                process_job(job, clients)
            except Exception as exc:
                print(f"[err] process_job: {exc}", file=sys.stderr)
            continue

        # Idle — first reclaim any job a crashed executor orphaned (its
        # heartbeat is now stale), then wait for a notification or poll. This
        # catches an OOM that restarted us faster than the staleness window:
        # we re-check every ~30s until the orphan crosses it and we requeue it.
        try:
            recovered = db.sync_requeue_stale_running()
            if recovered:
                print(f"[*] Reclaimed {recovered} stale job(s) — requeued to resume.")
                continue  # straight back to claim the requeued job
        except Exception:
            pass

        if listener_conn:
            try:
                _wait_for_notification(listener_conn, timeout=30)
            except Exception as exc:
                print(f"[warn] listener died, reconnecting: {exc}")
                try:
                    listener_conn.close()
                except Exception:
                    pass
                try:
                    listener_conn = db.sync_create_listener_conn()
                except Exception:
                    listener_conn = None
                    time.sleep(10)
        else:
            time.sleep(30)
            try:
                listener_conn = db.sync_create_listener_conn()
                print("[*] LISTEN/NOTIFY reconnected.")
            except Exception:
                pass

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
