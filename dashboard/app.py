"""FastAPI dashboard.

Pages render via Jinja2; API endpoints return HTML fragments for htmx
(or JSON for the live US map). SSE is mounted but only useful in local mode
— Vercel's serverless model cannot hold streaming connections open, so the
htmx polling fallback runs there.
"""
from __future__ import annotations

import asyncio
import html
import json
import os
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv
from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.responses import (
    FileResponse, HTMLResponse, JSONResponse, PlainTextResponse,
    RedirectResponse, StreamingResponse,
)
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.sessions import SessionMiddleware

load_dotenv()

from dashboard import db, sheets  # noqa: E402
from dashboard import openai_synonyms  # noqa: E402
from dashboard.job_queue import (  # noqa: E402
    approve_job, cancel_job, enqueue_job, get_clients, get_client,
    load_clients, pause_job, reject_job, resume_job,
    subscribe, unsubscribe, progress_cache,
)

ROOT = Path(__file__).resolve().parent
PROJECT_ROOT = ROOT.parent
STATIC_DIR = ROOT / "static"
TEMPLATES_DIR = ROOT / "templates"

templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

# Signed-cookie session secret. Set SESSION_SECRET in the environment so
# sessions survive restarts/redeploys; otherwise we fall back to an ephemeral
# secret (everyone is logged out on each restart).
SESSION_SECRET = os.getenv("SESSION_SECRET") or secrets.token_hex(32)
if not os.getenv("SESSION_SECRET"):
    print("[warn] SESSION_SECRET not set — using an ephemeral secret; "
          "users will be logged out on restart. Set SESSION_SECRET to fix.")

# Paths reachable without a session. Everything else requires login.
PUBLIC_PATHS = {"/login", "/logout", "/api/health", "/sw.js", "/favicon.ico"}


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        await db.init_db()
    except Exception as exc:
        print(f"[warn] init_db: {exc}")
    try:
        await db.ensure_admin(
            os.getenv("ADMIN_EMAIL", "admin@example.com"),
            os.getenv("ADMIN_PASSWORD"),
            os.getenv("ADMIN_NAME", "Admin"),
        )
    except Exception as exc:
        print(f"[warn] ensure_admin: {exc}")
    load_clients()
    yield


app = FastAPI(lifespan=lifespan)


async def _auth_dispatch(request: Request, call_next):
    """Gate every request behind a session, except PUBLIC_PATHS and /static.

    For htmx requests we return an HX-Redirect so the browser navigates to
    /login; for other API calls a bare 401; for page loads a 303 redirect.
    """
    path = request.url.path
    if path in PUBLIC_PATHS or path.startswith("/static/"):
        return await call_next(request)
    if request.session.get("user"):
        return await call_next(request)
    if request.headers.get("HX-Request") == "true":
        resp = PlainTextResponse("", status_code=200)
        resp.headers["HX-Redirect"] = "/login"
        return resp
    if path.startswith("/api/"):
        return PlainTextResponse("Unauthorized", status_code=401)
    return RedirectResponse("/login", status_code=303)


# Order matters: add the auth layer FIRST and SessionMiddleware LAST so the
# session is the OUTERMOST middleware and has populated request.session by the
# time the auth layer reads it.
app.add_middleware(BaseHTTPMiddleware, dispatch=_auth_dispatch)
app.add_middleware(
    SessionMiddleware,
    secret_key=SESSION_SECRET,
    max_age=60 * 60 * 24 * 14,  # 14 days
    same_site="lax",
    https_only=False,
)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ---------------------------------------------------------------------------
# Auth helpers
# ---------------------------------------------------------------------------

def _current_user(request: Request) -> Optional[dict]:
    return request.session.get("user")


def _is_admin(request: Request) -> bool:
    u = request.session.get("user")
    return bool(u and u.get("role") == "admin")


def _require_admin(request: Request) -> dict:
    u = request.session.get("user")
    if not u or u.get("role") != "admin":
        raise HTTPException(403, "Admin only")
    return u


def _can_see_job(request: Request, job: dict) -> bool:
    """Admins see every job; members see only the jobs they submitted."""
    u = request.session.get("user") or {}
    if u.get("role") == "admin":
        return True
    return bool(job) and job.get("requested_by") == u.get("email")


# ---------------------------------------------------------------------------
# Auth routes
# ---------------------------------------------------------------------------

@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    if request.session.get("user"):
        return RedirectResponse("/", status_code=303)
    return templates.TemplateResponse(request, "login.html", {"error": ""})


@app.post("/login", response_class=HTMLResponse)
async def login_submit(request: Request):
    form = await request.form()
    email = (form.get("email") or "").strip().lower()
    password = form.get("password") or ""
    user = await db.verify_user(email, password)
    if not user:
        return templates.TemplateResponse(
            request, "login.html",
            {"error": "Invalid username or password."},
            status_code=401,
        )
    request.session["user"] = {
        "email": user["email"],
        "name": user.get("name") or user["email"],
        "role": user.get("role") or "member",
    }
    return RedirectResponse("/", status_code=303)


@app.get("/logout")
async def logout(request: Request):
    request.session.clear()
    return RedirectResponse("/login", status_code=303)


# ---------------------------------------------------------------------------
# Page routes
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse)
async def index(request: Request, client: str = "default"):
    user = _current_user(request)
    is_admin = user.get("role") == "admin"
    if is_admin:
        jobs = await db.get_all_jobs(client_id=client, limit=20)
        pending_jobs = await db.get_pending_jobs(limit=50)
        # Admins approve from the dedicated panel, so keep pending out of the
        # "active jobs" list to avoid showing each pending job twice.
        active_statuses = ("queued", "running", "cancelling", "pausing", "paused")
    else:
        jobs = await db.get_all_jobs(requested_by=user["email"], limit=20)
        pending_jobs = []
        # Members see their own pending requests inline as "awaiting approval".
        active_statuses = ("queued", "running", "cancelling", "pausing", "paused", "pending")
    active = [j for j in jobs if j.get("status") in active_statuses]
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            "clients": get_clients(),
            "client_id": client,
            "active_jobs": active,
            "pending_jobs": pending_jobs,
            "current_user": user,
        },
    )


@app.get("/history", response_class=HTMLResponse)
async def history(request: Request, client: str = "default"):
    user = _current_user(request)
    if user.get("role") == "admin":
        jobs = await db.get_all_jobs(client_id=client, limit=200)
    else:
        jobs = await db.get_all_jobs(requested_by=user["email"], limit=200)
    return templates.TemplateResponse(
        request,
        "history.html",
        {
            "clients": get_clients(),
            "client_id": client,
            "jobs": jobs,
            "current_user": user,
        },
    )


# ---------------------------------------------------------------------------
# Worker liveness badge — a periodic "dip test".
#
# status='running' alone is a lie if the worker process died mid-job (the row
# stays 'running' forever). The real signal is whether the job's counters are
# still advancing. Each poll records (lead_count, cities) per active job and
# the wall-clock time they last changed; if nothing has moved for GRACE
# seconds we flip the badge to "no recent progress". The GRACE window is wide
# because the per-city Cloudflare email-enrichment phase can legitimately hold
# the counter flat for a couple of minutes between sheet appends.
# ---------------------------------------------------------------------------
_worker_liveness: dict[str, dict] = {}  # job_id -> {"sig": (...), "since": ts}
_WORKER_FRESH_S = 90    # within this since last movement => pulsing/clearly live
_WORKER_GRACE_S = 240   # no movement beyond this => treat as stalled/down


def _fmt_ago(secs: float) -> str:
    s = int(max(secs, 0))
    if s < 60:
        return f"{s}s ago"
    if s < 3600:
        return f"{s // 60}m ago"
    return f"{s // 3600}h ago"


@app.get("/api/worker/status", response_class=HTMLResponse)
async def worker_status(request: Request):
    """Tiny HTML fragment for the sidebar badge. Polled by htmx every ~20s."""
    user = _current_user(request)
    is_admin = user.get("role") == "admin"
    jobs = await db.get_active_jobs(
        requested_by=None if is_admin else user["email"]
    )

    now = time.time()
    active_ids: set[str] = set()
    tracked: list[tuple[dict, float]] = []  # (job, seconds_since_last_movement)
    for j in jobs:
        jid = j["id"]
        active_ids.add(jid)
        sig = (j.get("lead_count") or 0, len(j.get("scraped_cities") or []))
        prev = _worker_liveness.get(jid)
        since = prev["since"] if (prev and prev["sig"] == sig) else now
        _worker_liveness[jid] = {"sig": sig, "since": since}
        tracked.append((j, now - since))
    # Forget jobs that are no longer active so the dict can't grow unbounded.
    for jid in list(_worker_liveness):
        if jid not in active_ids:
            _worker_liveness.pop(jid, None)

    if not tracked:
        ws = {"state": "idle"}
    else:
        tracked.sort(key=lambda t: t[1])  # freshest-moving job represents us
        job, age = tracked[0]
        leads = job.get("lead_count") or 0
        n_more = len(tracked) - 1
        sub = f"{job.get('query') or 'scrape'} · {leads:,} leads"
        if n_more:
            sub += f" · +{n_more} more"
        if age <= _WORKER_GRACE_S:
            ws = {
                "state": "running",
                "dot_cls": "bg-emerald-500",
                "text_cls": "text-emerald-700",
                "pulse": age <= _WORKER_FRESH_S,
                "label": "Running",
                "sub": sub,
                "age": "updated " + _fmt_ago(age),
                "job_id": job["id"],
            }
        else:
            ws = {
                "state": "stalled",
                "dot_cls": "bg-red-500",
                "text_cls": "text-red-700",
                "pulse": False,
                "label": "No recent progress",
                "sub": sub,
                "age": "last update " + _fmt_ago(age),
                "job_id": job["id"],
            }
    return templates.TemplateResponse(request, "_worker_status.html", {"ws": ws})


# 30-second cache for sheet stats so we don't hammer Google's API on every
# job_detail render or htmx poll.
_sheet_stats_cache: dict[str, dict] = {}

async def _get_sheet_stats(sheet_id: str) -> dict | None:
    if not sheet_id:
        return None
    cached = _sheet_stats_cache.get(sheet_id)
    now = time.monotonic()
    if cached and now - cached["ts"] < 30:
        return cached["data"]
    data = await asyncio.to_thread(sheets.count_sheet_stats, sheet_id)
    _sheet_stats_cache[sheet_id] = {"ts": now, "data": data}
    return data


@app.get("/job/{job_id}", response_class=HTMLResponse)
async def job_detail(request: Request, job_id: str):
    job = await db.get_job(job_id)
    if not job or not _can_see_job(request, job):
        raise HTTPException(404, "Job not found")
    sheet_stats = await _get_sheet_stats(job.get("sheet_id") or "")
    return templates.TemplateResponse(
        request,
        "job_detail.html",
        {
            "clients": get_clients(),
            "client_id": job.get("client_id") or "default",
            "job": job,
            "sheet_stats": sheet_stats,
            "scraped_cities_json": json.dumps(job.get("scraped_cities") or []),
            "current_user": _current_user(request),
        },
    )


@app.get("/api/jobs/{job_id}/sheet-stats", response_class=HTMLResponse)
async def api_job_sheet_stats(request: Request, job_id: str):
    """htmx polling endpoint — returns the stats grid as fresh HTML.
    Cached 30s by _get_sheet_stats so it's cheap to poll every 15-30s.
    """
    job = await db.get_job(job_id)
    if not job or not _can_see_job(request, job):
        return HTMLResponse("", status_code=404)
    stats = await _get_sheet_stats(job.get("sheet_id") or "")
    is_running = (job.get("status") or "") in ("running", "queued", "cancelling")
    poll_attrs = (
        f'hx-get="/api/jobs/{job_id}/sheet-stats" hx-trigger="every 20s" hx-swap="morph:outerHTML"'
        if is_running else ""
    )
    if not stats:
        return HTMLResponse(
            f'<div id="sheet-stats" {poll_attrs} class="text-xs text-muted-2">'
            f'Stats unavailable — sheet not yet created.</div>'
        )
    return HTMLResponse(
        f'<div id="sheet-stats" {poll_attrs} class="grid grid-cols-2 md:grid-cols-4 gap-3">'
        f'  <div class="card card-pad"><div class="text-xs text-muted">Leads</div>'
        f'    <div class="text-2xl font-semibold tabular-nums text-ink mt-1">{stats["leads"]:,}</div></div>'
        f'  <div class="card card-pad"><div class="text-xs text-muted">With email</div>'
        f'    <div class="text-2xl font-semibold tabular-nums text-emerald-600 mt-1">{stats["emails"]:,}</div>'
        f'    <div class="text-xs text-muted-2 mt-0.5">{(100*stats["emails"]//max(stats["leads"],1))}%</div></div>'
        f'  <div class="card card-pad"><div class="text-xs text-muted">With phone</div>'
        f'    <div class="text-2xl font-semibold tabular-nums text-ink mt-1">{stats["phones"]:,}</div>'
        f'    <div class="text-xs text-muted-2 mt-0.5">{(100*stats["phones"]//max(stats["leads"],1))}%</div></div>'
        f'  <div class="card card-pad"><div class="text-xs text-muted">With website</div>'
        f'    <div class="text-2xl font-semibold tabular-nums text-ink mt-1">{stats["websites"]:,}</div>'
        f'    <div class="text-xs text-muted-2 mt-0.5">{(100*stats["websites"]//max(stats["leads"],1))}%</div></div>'
        f'</div>'
    )


# ---------------------------------------------------------------------------
# Service worker
# ---------------------------------------------------------------------------

@app.get("/sw.js")
async def service_worker():
    p = STATIC_DIR / "sw.js"
    if p.exists():
        return FileResponse(p, media_type="application/javascript")
    return PlainTextResponse("", media_type="application/javascript")


# ---------------------------------------------------------------------------
# API: jobs
# ---------------------------------------------------------------------------

@app.post("/api/jobs", response_class=HTMLResponse)
async def api_create_job(request: Request):
    form = await request.form()
    query = (form.get("query") or "").strip()
    states = form.getlist("states")
    if not query or not states:
        return HTMLResponse(
            "<div class='text-red-400'>Query and at least one state are required.</div>",
            status_code=400,
        )

    # --- Coverage strategy: variants × zoom levels -------------------------
    # 1. Explicit custom variants from the textarea take precedence.
    # 2. Otherwise, if AI expansion is on, ask OpenAI for ~8 variants.
    # 3. Otherwise, the single base query.
    custom_variants_raw = (form.get("custom_variants") or "").strip()
    custom_variants = [
        v.strip() for v in custom_variants_raw.replace(",", "\n").splitlines() if v.strip()
    ]
    ai_expand = form.get("ai_expand") in ("on", "true", "1")
    if custom_variants:
        # Ensure base query is included so we don't accidentally drop it.
        query_variants = [query] + [v for v in custom_variants if v.lower() != query.lower()]
    elif ai_expand and openai_synonyms.is_configured():
        query_variants = await asyncio.to_thread(openai_synonyms.expand_query, query, 8)
    else:
        query_variants = [query]

    base_zoom = int(form.get("zoom") or 12)
    multi_zoom = form.get("multi_zoom") in ("on", "true", "1")
    zoom_levels = [12, 14, 16] if multi_zoom else [base_zoom]
    adaptive_grid = form.get("adaptive_grid") in ("on", "true", "1")
    domains_only = form.get("domains_only") in ("on", "true", "1")
    category_filter = (form.get("category_filter") or "").strip()

    job_data = {
        "client_id": form.get("client_id") or "default",
        "list_name": form.get("list_name") or "leads",
        "query": query,
        "states": states,
        "total_limit": _int_or_none(form.get("total_limit")),
        "limit_per_state": int(form.get("limit_per_state") or 100),
        "max_cities_per_state": _int_or_none(form.get("max_cities_per_state")),
        "country": (form.get("country") or "us").lower(),
        "zoom": base_zoom,
        "min_reviews": int(form.get("min_reviews") or 0),
        "max_reviews": _int_or_none(form.get("max_reviews")),
        "query_variants": query_variants,
        "zoom_levels": zoom_levels,
        "adaptive_grid": adaptive_grid,
        "domains_only": domains_only,
        "category_filter": category_filter or None,
    }

    # Approval gate: admins' searches run immediately (auto-approved); members'
    # searches are filed as 'pending' until an admin approves them.
    user = _current_user(request)
    job_data["requested_by"] = (user or {}).get("email")
    if user and user.get("role") == "admin":
        job_data["status"] = "queued"
        job_data["approved_by"] = user.get("email")
    else:
        job_data["status"] = "pending"

    job = await enqueue_job(job_data)
    return HTMLResponse(_render_status_block(job, polling=True, is_admin=_is_admin(request)))


@app.get("/api/jobs/{job_id}/status", response_class=HTMLResponse)
async def api_job_status(request: Request, job_id: str):
    job = await db.get_job(job_id)
    if not job:
        return HTMLResponse("<div class='text-red-400'>Job not found.</div>", status_code=404)
    if not _can_see_job(request, job):
        return HTMLResponse("", status_code=404)
    return HTMLResponse(_render_status_block(job, polling=True, is_admin=_is_admin(request)))


@app.post("/api/jobs/{job_id}/cancel", response_class=HTMLResponse)
async def api_job_cancel(request: Request, job_id: str):
    job = await db.get_job(job_id)
    if not job:
        return HTMLResponse("", status_code=404)
    if not _can_see_job(request, job):
        return HTMLResponse("", status_code=403)
    await cancel_job(job_id)
    job = await db.get_job(job_id)
    return HTMLResponse(_render_status_block(job, polling=True, is_admin=_is_admin(request)))


@app.post("/api/jobs/{job_id}/pause", response_class=HTMLResponse)
async def api_job_pause(request: Request, job_id: str):
    job = await db.get_job(job_id)
    if not job:
        return HTMLResponse("", status_code=404)
    if not _can_see_job(request, job):
        return HTMLResponse("", status_code=403)
    await pause_job(job_id)
    job = await db.get_job(job_id)
    return HTMLResponse(_render_status_block(job, polling=True, is_admin=_is_admin(request)))


@app.post("/api/jobs/{job_id}/resume", response_class=HTMLResponse)
async def api_job_resume(request: Request, job_id: str):
    job = await db.get_job(job_id)
    if not job:
        return HTMLResponse("", status_code=404)
    if not _can_see_job(request, job):
        return HTMLResponse("", status_code=403)
    await resume_job(job_id)
    job = await db.get_job(job_id)
    return HTMLResponse(_render_status_block(job, polling=True, is_admin=_is_admin(request)))


@app.post("/api/jobs/{job_id}/approve", response_class=HTMLResponse)
async def api_job_approve(request: Request, job_id: str):
    admin = _require_admin(request)
    await approve_job(job_id, admin["email"])
    job = await db.get_job(job_id)
    return HTMLResponse(_render_status_block(job, polling=True, is_admin=True))


@app.post("/api/jobs/{job_id}/reject", response_class=HTMLResponse)
async def api_job_reject(request: Request, job_id: str):
    admin = _require_admin(request)
    await reject_job(job_id, admin["email"])
    job = await db.get_job(job_id)
    return HTMLResponse(_render_status_block(job, polling=False, is_admin=True))


@app.get("/api/jobs/{job_id}/progress")
async def api_job_progress_sse(job_id: str, request: Request):
    """Local-mode SSE. On Vercel use the polling endpoint above."""
    job0 = await db.get_job(job_id)
    if not job0 or not _can_see_job(request, job0):
        raise HTTPException(404, "Job not found")
    is_admin = _is_admin(request)
    q = subscribe(job_id)

    async def event_stream():
        try:
            while True:
                if await request.is_disconnected():
                    return
                try:
                    event = await asyncio.wait_for(q.get(), timeout=30)
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                phase = event.get("phase")
                if phase in ("city_active", "city_done", "state_active", "state_done"):
                    yield f"event: map_update\ndata: {json.dumps(event)}\n\n"
                job = await db.get_job(job_id)
                if job:
                    html_block = _render_status_block(job, polling=False, is_admin=is_admin)
                    yield f"event: progress\ndata: {json.dumps({'html': html_block})}\n\n"
                if phase in ("done", "error", "cancelled"):
                    return
        finally:
            unsubscribe(job_id, q)

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/api/jobs/{job_id}/map")
async def api_job_map(job_id: str):
    data = await db.get_job_map_data(job_id)
    if data is None:
        raise HTTPException(404, "Job not found")
    return JSONResponse(data)


# ---------------------------------------------------------------------------
# API: filter export
# ---------------------------------------------------------------------------

@app.post("/api/jobs/{job_id}/filter-export", response_class=HTMLResponse)
async def api_filter_export(job_id: str, request: Request):
    job = await db.get_job(job_id)
    if not job or not job.get("sheet_id"):
        return HTMLResponse(
            "<div class='text-red-400'>No source sheet for this job.</div>",
            status_code=400,
        )

    form = await request.form()
    max_per_company = int(form.get("max_per_company") or 0)
    personal_only = form.get("personal_only") in ("on", "true", "1")
    verify = form.get("verify") in ("on", "true", "1")
    destination_folder = form.get("destination_folder") or ""
    custom_folder = form.get("custom_folder") or ""
    if destination_folder == "__custom__" and custom_folder:
        destination_folder = custom_folder

    await db.update_job(job_id, filter_status="running", filter_progress=0,
                        filtered_sheet_url=None, filtered_sheet_id=None)
    client = get_client(job.get("client_id") or "default") or {}

    loop = asyncio.get_running_loop()

    def progress(msg: str, pct: int) -> None:
        try:
            asyncio.run_coroutine_threadsafe(
                db.update_job(job_id, filter_progress=int(pct)),
                loop,
            )
        except Exception:
            pass

    async def run_filter():
        try:
            url, sid = await asyncio.to_thread(
                sheets.filter_and_export,
                job["sheet_id"], client, job.get("query") or "leads",
                max_per_company, personal_only, verify,
                destination_folder, progress,
            )
            await db.update_job(
                job_id, filter_status="done", filter_progress=100,
                filtered_sheet_url=url, filtered_sheet_id=sid,
            )
        except Exception as exc:
            await db.update_job(job_id, filter_status="error",
                                error_message=f"filter: {exc}")

    asyncio.create_task(run_filter())

    poll_block = (
        f"<div id='filter-status' hx-get='/api/jobs/{job_id}/filter-status' "
        f"hx-trigger='load delay:1s, every 2s' hx-swap='morph:outerHTML'>"
        f"<div class='text-sm text-zinc-400'>Filtering…</div>"
        f"</div>"
    )
    return HTMLResponse(poll_block)


@app.get("/api/jobs/{job_id}/filter-status", response_class=HTMLResponse)
async def api_filter_status(job_id: str):
    job = await db.get_job(job_id)
    if not job:
        return HTMLResponse("<div class='text-red-400'>Job not found.</div>",
                            status_code=404)
    status = job.get("filter_status")
    pct = int(job.get("filter_progress") or 0)
    if status == "done":
        url = job.get("filtered_sheet_url") or "#"
        return HTMLResponse(
            f"<div id='filter-status'>"
            f"<a href='{html.escape(url)}' target='_blank' class='btn-primary'>"
            f"Open filtered sheet"
            f"<svg width='13' height='13' viewBox='0 0 24 24' fill='none' stroke='currentColor' stroke-width='2.25'>"
            f"<path stroke-linecap='round' stroke-linejoin='round' d='M14 5h5v5M19 5l-7 7M5 5h6v2H7v10h10v-4h2v6H5z'/></svg>"
            f"</a></div>"
        )
    if status == "error":
        msg = html.escape(job.get("error_message") or "Filter failed")
        return HTMLResponse(
            f"<div id='filter-status' class='pill pill-dot pill-red'>{msg}</div>"
        )
    return HTMLResponse(
        f"<div id='filter-status' hx-get='/api/jobs/{job_id}/filter-status' "
        f"hx-trigger='every 2s' hx-swap='morph:outerHTML'>"
        f"<div class='text-sm text-muted-2'>Filtering… {pct}%</div>"
        f"<div class='h-1.5 bg-surface-2 rounded-full overflow-hidden mt-1.5'>"
        f"<div class='h-full bg-accent transition-all' style='width:{pct}%'></div></div>"
        f"</div>"
    )


# ---------------------------------------------------------------------------
# Team management (admin only)
# ---------------------------------------------------------------------------

@app.get("/team", response_class=HTMLResponse)
async def team_page(request: Request):
    _require_admin(request)
    users = await db.list_users()
    return templates.TemplateResponse(
        request,
        "team.html",
        {
            "clients": get_clients(),
            "client_id": "default",
            "users": users,
            "current_user": _current_user(request),
        },
    )


@app.post("/api/users")
async def api_create_user(request: Request):
    _require_admin(request)
    form = await request.form()
    email = (form.get("email") or "").strip().lower()
    name = (form.get("name") or "").strip()
    password = form.get("password") or ""
    role = form.get("role") or "member"
    if not email or not password:
        raise HTTPException(400, "Email and password are required")
    if await db.get_user_by_email(email):
        raise HTTPException(400, "A user with that email already exists")
    await db.create_user(email, name, password, role)
    return RedirectResponse("/team", status_code=303)


@app.post("/api/users/{user_id}/active")
async def api_set_user_active(request: Request, user_id: str):
    admin = _require_admin(request)
    form = await request.form()
    active = (form.get("active") or "true") == "true"
    await db.set_user_active(user_id, active)
    return RedirectResponse("/team", status_code=303)


@app.post("/api/users/{user_id}/delete")
async def api_delete_user(request: Request, user_id: str):
    admin = _require_admin(request)
    # Don't let an admin delete their own account out from under themselves.
    users = await db.list_users()
    target = next((u for u in users if u.get("id") == user_id), None)
    if target and target.get("email") == admin.get("email"):
        raise HTTPException(400, "You cannot delete your own account")
    await db.delete_user(user_id)
    return RedirectResponse("/team", status_code=303)


# ---------------------------------------------------------------------------
# API: misc
# ---------------------------------------------------------------------------

@app.get("/api/clients")
async def api_clients():
    return get_clients()


@app.get("/api/health")
async def api_health():
    try:
        await db.get_all_jobs(limit=1)
        return {"status": "ok"}
    except Exception as exc:
        return JSONResponse({"status": "error", "error": str(exc)}, status_code=500)


# ---------------------------------------------------------------------------
# HTML helpers
# ---------------------------------------------------------------------------

def _int_or_none(v):
    if v is None or v == "":
        return None
    try:
        return int(v)
    except Exception:
        return None


def _render_status_block(job: dict, polling: bool, is_admin: bool = False) -> str:
    if not job:
        return "<div class='pill pill-dot pill-red'>Job missing</div>"

    job_id = job["id"]
    status = job.get("status") or "queued"
    progress = int(job.get("progress") or 0)
    leads = int(job.get("lead_count") or 0)
    query = html.escape(job.get("query") or "")

    polling_attrs = (
        f"hx-get='/api/jobs/{job_id}/status' hx-trigger='every 3s' "
        f"hx-swap='morph:outerHTML'"
        if polling and status in ("queued", "running", "cancelling", "pausing", "pending")
        else ""
    )

    if status == "rejected":
        return (
            f"<div id='job-status-{job_id}' class='flex items-center gap-2.5'>"
            f"<span class='pill pill-dot pill-red'>rejected</span>"
            f"<span class='text-sm text-ink-2 truncate'>{query}</span></div>"
        )
    if status == "pending":
        if is_admin:
            # Static (no poll) so the Approve/Reject buttons aren't wiped mid-click.
            return (
                f"<div id='job-status-{job_id}' class='flex items-center justify-between gap-3'>"
                f"<div class='flex items-center gap-2.5 min-w-0'>"
                f"<span class='pill pill-dot pill-amber'>pending</span>"
                f"<span class='text-sm text-ink-2 truncate'>{query}</span></div>"
                f"<div class='flex items-center gap-2 shrink-0'>"
                f"<button hx-post='/api/jobs/{job_id}/approve' hx-target='#job-status-{job_id}' "
                f"hx-swap='morph:outerHTML' class='btn-primary text-xs py-1.5 px-3'>Approve</button>"
                f"<button hx-post='/api/jobs/{job_id}/reject' hx-target='#job-status-{job_id}' "
                f"hx-swap='morph:outerHTML' class='btn-ghost text-red-600 hover:bg-red-50'>Reject</button>"
                f"</div></div>"
            )
        return (
            f"<div id='job-status-{job_id}' {polling_attrs} class='flex items-center justify-between gap-3'>"
            f"<div class='flex items-center gap-2.5 min-w-0'>"
            f"<span class='pill pill-dot pill-amber'>pending</span>"
            f"<span class='text-sm text-ink-2 truncate'>{query}</span></div>"
            f"<span class='text-xs text-muted-2 shrink-0'>Waiting for admin approval</span>"
            f"</div>"
        )

    sheet_link = ""
    if status == "completed":
        if job.get("sheet_url"):
            sheet_link = (
                f"<a href='{html.escape(job['sheet_url'])}' target='_blank' class='btn-secondary text-xs'>"
                f"Open sheet"
                f"<svg width='11' height='11' viewBox='0 0 24 24' fill='none' stroke='currentColor' stroke-width='2.25'>"
                f"<path stroke-linecap='round' stroke-linejoin='round' d='M14 5h5v5M19 5l-7 7M5 5h6v2H7v10h10v-4h2v6H5z'/></svg>"
                f"</a>"
            )
        return (
            f"<div id='job-status-{job_id}' class='flex items-center justify-between gap-3'>"
            f"<div class='flex items-center gap-2.5'>"
            f"<span class='pill pill-dot pill-emerald'>completed</span>"
            f"<span class='text-sm text-ink-2'>{query} — <span class='font-medium text-ink'>{leads}</span> leads</span>"
            f"</div>{sheet_link}</div>"
        )
    if status == "cancelled":
        if job.get("sheet_url"):
            sheet_link = (
                f"<a href='{html.escape(job['sheet_url'])}' target='_blank' class='btn-secondary text-xs'>"
                f"Open partial sheet</a>"
            )
        return (
            f"<div id='job-status-{job_id}' class='flex items-center justify-between gap-3'>"
            f"<div class='flex items-center gap-2.5'>"
            f"<span class='pill pill-dot pill-amber'>cancelled</span>"
            f"<span class='text-sm text-ink-2'>{query} — {leads} leads saved</span>"
            f"</div>{sheet_link}</div>"
        )
    if status == "failed":
        msg = html.escape(job.get("error_message") or "Unknown error")[:140]
        return (
            f"<div id='job-status-{job_id}'>"
            f"<div class='flex items-start gap-2.5'>"
            f"<span class='pill pill-dot pill-red'>failed</span>"
            f"<span class='text-sm text-ink-2'>{query}</span></div>"
            f"<div class='text-xs text-red-600 mt-1.5'>{msg}</div></div>"
        )
    if status == "paused":
        # Static (no poll) so the Resume button persists. The streaming sheet
        # already holds every scraped lead; Resume continues from there.
        sheet_link = ""
        if job.get("sheet_url"):
            sheet_link = (
                f"<a href='{html.escape(job['sheet_url'])}' target='_blank' "
                f"class='btn-secondary text-xs'>Open sheet</a>"
            )
        return (
            f"<div id='job-status-{job_id}' class='flex items-center justify-between gap-3'>"
            f"<div class='flex items-center gap-2.5 min-w-0'>"
            f"<span class='pill pill-dot pill-zinc'>paused</span>"
            f"<span class='text-sm text-ink-2 truncate'>{query} — {leads} leads so far</span></div>"
            f"<div class='flex items-center gap-2 shrink-0'>{sheet_link}"
            f"<button hx-post='/api/jobs/{job_id}/resume' hx-target='#job-status-{job_id}' "
            f"hx-swap='morph:outerHTML' class='btn-primary text-xs py-1.5 px-3'>Resume</button>"
            f"</div></div>"
        )

    bar_color = "bg-accent" if status == "running" else "bg-amber-400"
    label = {
        "queued": "queued",
        "running": "running",
        "cancelling": "stopping…",
        "pausing": "pausing…",
    }.get(status, status)
    pill_cls = {
        "queued": "pill-amber",
        "running": "pill-cyan",
        "cancelling": "pill-amber",
        "pausing": "pill-amber",
    }.get(status, "pill-zinc")
    # While stopping/pausing, show no action buttons; otherwise offer Pause + Stop.
    if status in ("cancelling", "pausing"):
        action_btns = ""
    else:
        action_btns = (
            f"<button hx-post='/api/jobs/{job_id}/pause' "
            f"hx-target='#job-status-{job_id}' hx-swap='morph:outerHTML' "
            f"class='btn-ghost text-amber-700 hover:bg-amber-50'>Pause</button>"
            f"<button hx-post='/api/jobs/{job_id}/cancel' "
            f"hx-target='#job-status-{job_id}' hx-swap='morph:outerHTML' "
            f"class='btn-ghost text-red-600 hover:bg-red-50'>Stop</button>"
        )

    return (
        f"<div id='job-status-{job_id}' {polling_attrs}>"
        f"<div class='flex items-center justify-between gap-3 mb-2'>"
        f"<div class='flex items-center gap-2.5 min-w-0'>"
        f"<span class='pill pill-dot {pill_cls}'>{label}</span>"
        f"<span class='text-sm text-ink-2 truncate'>{query}</span></div>"
        f"<div class='flex items-center gap-2 shrink-0'>"
        f"<span class='text-xs tabular-nums text-muted-2'>{progress}% · {leads} leads</span>{action_btns}</div>"
        f"</div>"
        f"<div class='h-1.5 bg-surface-2 rounded-full overflow-hidden'>"
        f"<div class='h-full {bar_color}' style='width:{progress}%;transition:width .8s ease-out'></div></div>"
        f"</div>"
    )
