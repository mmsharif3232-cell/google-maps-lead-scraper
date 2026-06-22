"""Dual-driver Postgres layer for Neon.

Two drivers:
* psycopg (async) — used by FastAPI. Always pass prepare_threshold=None so
  Neon's connection pooler doesn't see prepared statements.
* pg8000 (sync) — used by the standalone worker. pg8000 is incompatible with
  the Neon pooler, so we strip "-pooler" from the hostname here.

We expose:
  init_db / sync_init_db          — create schema + run forward migrations
  create_job / update_job / get_job
  get_job_progress / get_job_map_data / get_all_jobs
  sync_claim_next_job             — atomic FOR UPDATE SKIP LOCKED
  sync_update_job / sync_check_job_status / sync_get_job
  sync_create_listener_conn       — for LISTEN/NOTIFY
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import secrets
import ssl
import threading
import time as time_module
import uuid
from datetime import datetime, timezone
from typing import Any, Optional
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit

try:
    import psycopg  # type: ignore
    from psycopg.rows import dict_row  # type: ignore
except Exception:  # pragma: no cover
    psycopg = None  # type: ignore
    dict_row = None  # type: ignore

try:
    import pg8000.dbapi  # type: ignore
except Exception:  # pragma: no cover
    pg8000 = None  # type: ignore


JOB_STATUSES = (
    "pending", "queued", "running", "cancelling", "cancelled",
    "completed", "failed", "rejected",
    # Pause/resume: 'pausing' is the transient signal (like 'cancelling') that
    # the worker watches for; on seeing it the job stops and lands in 'paused'
    # — a non-terminal, resumable state. Resuming flips it back to 'queued'.
    "pausing", "paused",
)

# Whitelist for safe column interpolation in update_job/sync_update_job.
# Both functions interpolate kwargs keys into the SET clause; an attacker (or
# a buggy internal caller) passing a key like "x=1, error_message=(SELECT...)"
# would otherwise inject SQL. Keeping the whitelist explicit means new columns
# require a deliberate addition here.
_UPDATABLE_COLUMNS = frozenset({
    "client_id", "list_name", "query", "states", "total_limit",
    "limit_per_state", "country", "zoom", "min_reviews", "max_reviews",
    "status", "progress", "lead_count", "sheet_url", "sheet_id", "csv_path",
    "scraped_cities", "error_message", "started_at", "completed_at",
    "filtered_sheet_url", "filtered_sheet_id", "filter_status", "filter_progress",
    "max_cities_per_state", "query_variants", "zoom_levels", "adaptive_grid",
    "domains_only", "category_filter", "requested_by", "approved_by",
})


def _safe_update_fields(fields: dict) -> dict:
    """Drop any kwargs key not on the column whitelist."""
    return {k: v for k, v in fields.items() if k in _UPDATABLE_COLUMNS}


# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------

def _get_conn_str() -> str:
    url = os.getenv("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL is not set")
    parts = urlsplit(url)
    qs = dict(parse_qsl(parts.query))
    # Neon sometimes adds channel_binding=require, which psycopg dislikes.
    qs.pop("channel_binding", None)
    new_query = urlencode(qs)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, new_query, parts.fragment))


def _strip_pooler(url: str) -> str:
    """pg8000 cannot use Neon's pooler — strip -pooler from hostname."""
    parts = urlsplit(url)
    host = parts.hostname or ""
    new_host = host.replace("-pooler", "")
    if parts.username:
        userinfo = parts.username
        if parts.password:
            userinfo += f":{parts.password}"
        userinfo += "@"
    else:
        userinfo = ""
    new_netloc = f"{userinfo}{new_host}"
    if parts.port:
        new_netloc += f":{parts.port}"
    return urlunsplit((parts.scheme, new_netloc, parts.path, parts.query, parts.fragment))


def _to_transaction_mode(url: str) -> str:
    """Convert a Supabase session-pooler URL (port 5432) to transaction-pooler
    (port 6543). Transaction mode doesn't enforce the 15-connection session cap
    — clients are multiplexed onto a smaller set of Postgres backends — which
    is exactly what we want for parallel worker DB writes.

    LISTEN/NOTIFY needs session state and stays on the 5432 connection.
    """
    parts = urlsplit(url)
    host = parts.hostname or ""
    # Heuristic: any Supabase pooler URL becomes the transaction pooler URL.
    if "pooler.supabase.com" not in host:
        return url
    userinfo = ""
    if parts.username:
        userinfo = parts.username
        if parts.password:
            userinfo += f":{parts.password}"
        userinfo += "@"
    new_netloc = f"{userinfo}{host}:6543"
    return urlunsplit((parts.scheme, new_netloc, parts.path, parts.query, parts.fragment))


async def _async_conn():
    if psycopg is None:
        raise RuntimeError("psycopg not installed")
    conn_str = _get_conn_str()
    return await psycopg.AsyncConnection.connect(conn_str, prepare_threshold=None)


def _new_sync_conn(use_transaction_mode: bool = True):
    """Open a fresh pg8000 connection.

    use_transaction_mode=True (default for worker writes): connects to
       Supabase's transaction-mode pooler on port 6543 — no 15-connection
       cap, ideal for parallel DB writes.
    use_transaction_mode=False: keeps the original session-mode port (5432).
       Required for LISTEN/NOTIFY which needs persistent session state.
    """
    if pg8000 is None:
        raise RuntimeError("pg8000 not installed")
    url = _strip_pooler(_get_conn_str())
    if use_transaction_mode:
        url = _to_transaction_mode(url)
    parts = urlsplit(url)
    host = parts.hostname
    port = parts.port or 5432
    # urlsplit returns username/password percent-encoded; pg8000 expects raw
    # bytes. Without unquote a password like "MyPass123!" (URL-encoded as
    # "MyPass123%21") would be sent as the literal "MyPass123%21" and
    # auth would fail with password mismatch.
    user = unquote(parts.username) if parts.username else None
    password = unquote(parts.password) if parts.password else None
    database = (parts.path or "/").lstrip("/") or "postgres"

    ctx = ssl.create_default_context()
    # Supabase's Supavisor pooler presents a cert chain that Homebrew Python's
    # trust store doesn't always accept ("self-signed certificate in chain").
    # We keep TLS on for encryption-in-transit but skip strict chain verify —
    # the equivalent of libpq's sslmode=require (no verify-ca/full).
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return pg8000.dbapi.connect(
        host=host, port=port, user=user, password=password,
        database=database, ssl_context=ctx,
    )


# ---------------------------------------------------------------------------
# Sync connection — single shared persistent connection + lock.
#
# Why: Supabase session-mode pooler caps at 15 client sessions, and we hit
# that with per-thread connections. Single shared conn means we hold exactly
# one Supabase session no matter how many worker threads spin up. The lock
# serializes queries — slower per-call than parallel connections — but
# combined with the callback-throttling in job_queue/worker, we never need
# more than ~1 DB write/sec anyway, so this is the right trade.
#
# The LISTEN/NOTIFY listener is a separate dedicated connection
# (sync_create_listener_conn → _new_sync_conn with use_transaction_mode=False)
# so it doesn't block hot query traffic.
# ---------------------------------------------------------------------------

_shared_conn = None
_shared_conn_lock = threading.Lock()


def _sync_conn():
    """Get the shared connection, opening it if needed. Caller MUST hold
    _shared_conn_lock when using the returned conn — pg8000 connections are
    not thread-safe even with separate cursors.
    """
    global _shared_conn
    if _shared_conn is None:
        _shared_conn = _new_sync_conn(use_transaction_mode=False)
    return _shared_conn


def _sync_run(fn):
    """Run fn(conn) under the shared-connection lock, with one automatic
    reconnect on transient failure."""
    global _shared_conn
    last_exc = None
    for attempt in range(2):
        with _shared_conn_lock:
            try:
                return fn(_sync_conn())
            except Exception as exc:
                last_exc = exc
                try:
                    if _shared_conn is not None:
                        _shared_conn.close()
                except Exception:
                    pass
                _shared_conn = None
        if attempt == 0:
            time_module.sleep(0.1)
    if last_exc:
        raise last_exc


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    client_id TEXT NOT NULL DEFAULT 'default',
    list_name TEXT NOT NULL DEFAULT 'leads',
    query TEXT NOT NULL,
    states TEXT NOT NULL DEFAULT '[]',
    total_limit INTEGER,
    limit_per_state INTEGER NOT NULL DEFAULT 100,
    country TEXT NOT NULL DEFAULT 'us',
    zoom INTEGER NOT NULL DEFAULT 12,
    min_reviews INTEGER NOT NULL DEFAULT 0,
    max_reviews INTEGER,
    status TEXT NOT NULL DEFAULT 'queued',
    progress INTEGER NOT NULL DEFAULT 0,
    lead_count INTEGER NOT NULL DEFAULT 0,
    sheet_url TEXT,
    sheet_id TEXT,
    csv_path TEXT,
    scraped_cities TEXT NOT NULL DEFAULT '[]',
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);
"""

MIGRATIONS_SQL = [
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS filtered_sheet_url TEXT",
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS filtered_sheet_id TEXT",
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS filter_status TEXT",
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS filter_progress INTEGER",
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS max_cities_per_state INTEGER",
    # Multi-dimensional coverage knobs:
    #   query_variants — JSON array of search terms (cross-multiplied with cities × zooms).
    #   zoom_levels    — JSON array of zoom values (e.g. [12, 14, 16] for multi-zoom).
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS query_variants TEXT",
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS zoom_levels TEXT",
    # Recursive quadrant subdivision on per-city API saturation. Off by
    # default; on multiplies dense-metro coverage at proportional cost.
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS adaptive_grid BOOLEAN DEFAULT FALSE",
    # domains_only — skip the per-site email scrape; emit one row per business
    # with a blank email. The fast "just give me the URLs" mode for Apollo.
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS domains_only BOOLEAN DEFAULT FALSE",
    # category_filter — keep only businesses whose primary Google category
    # matches exactly (e.g. "Environmental consultant"). NULL/empty = no filter.
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS category_filter TEXT",
    # Auth / approval gate:
    #   requested_by — email of the member/admin who submitted the job.
    #   approved_by  — email of the admin who approved it (or the admin's own
    #                  email when an admin self-submits and auto-approves).
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS requested_by TEXT",
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS approved_by TEXT",
    # Crash-recovery heartbeat. Refreshed on every progress write (<=5s while a
    # scrape is alive). A 'running' job whose heartbeat is minutes stale means
    # its executor died without the graceful SIGTERM unclaim (e.g. OOM SIGKILL,
    # power cut) — the startup/idle sweep requeues it. See sync_requeue_stale_running.
    "ALTER TABLE jobs ADD COLUMN IF NOT EXISTS last_progress_at TIMESTAMPTZ",
    # Team accounts. Kept here (not in SCHEMA_SQL) as a single-statement
    # migration so both the psycopg and pg8000 drivers create it — neither
    # reliably runs multiple semicolon-separated statements in one execute().
    """
    CREATE TABLE IF NOT EXISTS users (
        id TEXT PRIMARY KEY,
        email TEXT NOT NULL UNIQUE,
        name TEXT NOT NULL DEFAULT '',
        password_hash TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'member',
        active BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
]


# ---------------------------------------------------------------------------
# Sync API (worker)
# ---------------------------------------------------------------------------

def sync_init_db() -> None:
    def _do(conn):
        cur = conn.cursor()
        cur.execute(SCHEMA_SQL)
        for stmt in MIGRATIONS_SQL:
            cur.execute(stmt)
        conn.commit()
    _sync_run(_do)


def _row_to_dict(cur, row) -> dict:
    cols = [d[0] for d in cur.description]
    return dict(zip(cols, row))


def sync_get_job(job_id: str) -> Optional[dict]:
    def _do(conn):
        cur = conn.cursor()
        cur.execute("SELECT * FROM jobs WHERE id = %s", (job_id,))
        row = cur.fetchone()
        return _row_to_dict(cur, row) if row else None
    return _sync_run(_do)


def sync_check_job_status(job_id: str) -> Optional[str]:
    def _do(conn):
        cur = conn.cursor()
        cur.execute("SELECT status FROM jobs WHERE id = %s", (job_id,))
        row = cur.fetchone()
        return row[0] if row else None
    return _sync_run(_do)


def sync_update_job(job_id: str, **fields) -> None:
    fields = _safe_update_fields(fields)
    if not fields:
        return
    keys = list(fields.keys())
    set_clause = ", ".join(f"{k} = %s" for k in keys)
    # Stamp the crash-recovery heartbeat on every write. Both executors call
    # this from their throttled progress callback (<=5s), so a live scrape's
    # heartbeat stays fresh and the stale-job sweep never false-positives it.
    set_clause += ", last_progress_at = NOW()"
    values = [_jsonify(fields[k]) for k in keys]
    values.append(job_id)
    def _do(conn):
        cur = conn.cursor()
        cur.execute(f"UPDATE jobs SET {set_clause} WHERE id = %s", values)
        conn.commit()
    _sync_run(_do)


def sync_claim_next_job() -> Optional[dict]:
    """Atomically claim a queued job and mark it running."""
    def _do(conn):
        cur = conn.cursor()
        cur.execute(
            """
            UPDATE jobs SET status = 'running', started_at = NOW(),
                            last_progress_at = NOW()
            WHERE id = (
                SELECT id FROM jobs
                WHERE status = 'queued'
                ORDER BY created_at
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            RETURNING *
            """
        )
        row = cur.fetchone()
        conn.commit()
        return _row_to_dict(cur, row) if row else None
    return _sync_run(_do)


def sync_requeue_stale_running(stale_seconds: int = 300) -> int:
    """Crash recovery: requeue jobs stuck in 'running' whose executor died.

    An OOM is a SIGKILL — uncatchable — so the worker's graceful SIGTERM
    'unclaim' handler never runs and the job is orphaned in 'running' forever.
    This sweep flips such jobs back to 'queued' so the next claim picks them up
    and resumes from the DB's scraped_cities.

    Safe with multiple executors (standalone worker + the web in-process
    runner): a *live* executor refreshes last_progress_at every <=5s via
    sync_update_job, so only jobs stale beyond stale_seconds (default 5 min —
    far longer than any slow-but-alive gap) are touched. COALESCE with
    started_at protects a just-claimed job that hasn't written progress yet.
    Returns the number of jobs requeued.
    """
    def _do(conn):
        cur = conn.cursor()
        cur.execute(
            """
            UPDATE jobs SET status = 'queued', error_message = NULL
            WHERE status = 'running'
              AND COALESCE(last_progress_at, started_at) < NOW() - make_interval(secs => %s)
            """,
            (int(stale_seconds),),
        )
        n = cur.rowcount
        conn.commit()
        return n
    return _sync_run(_do)


def sync_create_listener_conn():
    """Persistent connection used for LISTEN/NOTIFY by the worker.

    Uses session-mode pooler (port 5432) — LISTEN/NOTIFY needs durable
    session state which the transaction pooler doesn't provide. This is the
    single session-mode connection we hold; everything else uses transaction.
    """
    conn = _new_sync_conn(use_transaction_mode=False)
    cur = conn.cursor()
    cur.execute("LISTEN job_created")
    conn.commit()
    return conn


def _jsonify(value):
    if isinstance(value, (list, dict)):
        return json.dumps(value)
    return value


# ---------------------------------------------------------------------------
# Async API (FastAPI)
# ---------------------------------------------------------------------------

async def init_db() -> None:
    conn = await _async_conn()
    try:
        async with conn.cursor() as cur:
            await cur.execute(SCHEMA_SQL)
            for stmt in MIGRATIONS_SQL:
                await cur.execute(stmt)
        await conn.commit()
    finally:
        await conn.close()


def notify_job_created() -> None:
    """Nudge the worker via NOTIFY. Uses _sync_run so the pooled connection
    auto-reconnects on transient failures; if even that fails, the worker's
    30s polling fallback picks the job up anyway."""
    def _notify(conn):
        c = conn.cursor()
        c.execute("NOTIFY job_created")
        conn.commit()
    _sync_run(_notify)


async def create_job(job_data: dict) -> dict:
    job_id = job_data.get("id") or uuid.uuid4().hex
    status = job_data.get("status") or "queued"
    if status not in JOB_STATUSES:
        status = "queued"
    fields = {
        "id": job_id,
        "client_id": job_data.get("client_id") or "default",
        "list_name": job_data.get("list_name") or "leads",
        "query": job_data["query"],
        "states": json.dumps(list(job_data.get("states") or [])),
        "total_limit": job_data.get("total_limit"),
        "limit_per_state": int(job_data.get("limit_per_state") or 100),
        "country": (job_data.get("country") or "us").lower(),
        "zoom": int(job_data.get("zoom") or 12),
        "min_reviews": int(job_data.get("min_reviews") or 0),
        "max_reviews": job_data.get("max_reviews"),
        "max_cities_per_state": job_data.get("max_cities_per_state"),
        "query_variants": json.dumps(list(job_data.get("query_variants") or [])) or None,
        "zoom_levels": json.dumps(list(job_data.get("zoom_levels") or [])) or None,
        "adaptive_grid": bool(job_data.get("adaptive_grid")),
        "domains_only": bool(job_data.get("domains_only")),
        "category_filter": (job_data.get("category_filter") or None),
        "status": status,
        "progress": 0,
        "lead_count": 0,
        "scraped_cities": "[]",
        "requested_by": job_data.get("requested_by"),
        "approved_by": job_data.get("approved_by"),
    }

    cols = ", ".join(fields.keys())
    placeholders = ", ".join(["%s"] * len(fields))
    values = list(fields.values())

    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"INSERT INTO jobs ({cols}) VALUES ({placeholders}) RETURNING *",
                values,
            )
            row = await cur.fetchone()
        await conn.commit()
    finally:
        await conn.close()

    # Only wake the worker for jobs that are actually runnable. A 'pending'
    # job sits untouched until an admin approves it (which re-NOTIFYs).
    if status == "queued":
        try:
            notify_job_created()
        except Exception:
            pass

    return _row_normalize(row)


async def update_job(job_id: str, **fields) -> None:
    fields = _safe_update_fields(fields)
    if not fields:
        return
    keys = list(fields.keys())
    set_clause = ", ".join(f"{k} = %s" for k in keys)
    values = [_jsonify(fields[k]) for k in keys]
    values.append(job_id)
    conn = await _async_conn()
    try:
        async with conn.cursor() as cur:
            await cur.execute(f"UPDATE jobs SET {set_clause} WHERE id = %s", values)
        await conn.commit()
    finally:
        await conn.close()


async def get_job(job_id: str) -> Optional[dict]:
    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM jobs WHERE id = %s", (job_id,))
            row = await cur.fetchone()
    finally:
        await conn.close()
    return _row_normalize(row) if row else None


async def get_job_progress(job_id: str) -> Optional[dict]:
    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT id, status, progress, lead_count, error_message, "
                "sheet_url, filter_status, filter_progress, filtered_sheet_url "
                "FROM jobs WHERE id = %s",
                (job_id,),
            )
            row = await cur.fetchone()
    finally:
        await conn.close()
    return dict(row) if row else None


async def get_job_map_data(job_id: str) -> Optional[dict]:
    job = await get_job(job_id)
    if not job:
        return None
    cities = job.get("scraped_cities") or []
    states = sorted({c.get("state") for c in cities if c.get("state")})
    active_state = None
    if job.get("status") == "running":
        # The most recently appended city is "active".
        if cities:
            active_state = cities[-1].get("state")
    return {
        "active_state": active_state,
        "done_states": states,
        "cities": cities,
    }


async def get_all_jobs(
    client_id: Optional[str] = None,
    limit: int = 200,
    requested_by: Optional[str] = None,
) -> list[dict]:
    """List jobs newest-first.

    requested_by scopes results to a single submitter — used to enforce the
    "members see only their own jobs" visibility rule. client_id and
    requested_by can be combined (AND).
    """
    clauses: list[str] = []
    params: list[Any] = []
    if client_id:
        clauses.append("client_id = %s")
        params.append(client_id)
    if requested_by:
        clauses.append("requested_by = %s")
        params.append(requested_by)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    params.append(limit)
    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT * FROM jobs {where} ORDER BY created_at DESC LIMIT %s",
                params,
            )
            rows = await cur.fetchall()
    finally:
        await conn.close()
    return [_row_normalize(r) for r in rows]


async def get_pending_jobs(limit: int = 200) -> list[dict]:
    """All jobs awaiting admin approval, oldest-first (FIFO review order)."""
    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT * FROM jobs WHERE status = 'pending' "
                "ORDER BY created_at ASC LIMIT %s",
                (limit,),
            )
            rows = await cur.fetchall()
    finally:
        await conn.close()
    return [_row_normalize(r) for r in rows]


async def get_active_jobs(requested_by: Optional[str] = None) -> list[dict]:
    """Jobs currently executing (running or cancelling), freshest-started first.

    Powers the worker-liveness badge. Optionally scoped to a single submitter
    so members only ever see their own job in the badge.
    """
    clauses = ["status IN ('running', 'cancelling', 'pausing')"]
    params: list[Any] = []
    if requested_by:
        clauses.append("requested_by = %s")
        params.append(requested_by)
    where = "WHERE " + " AND ".join(clauses)
    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT * FROM jobs {where} ORDER BY started_at DESC NULLS LAST",
                params,
            )
            rows = await cur.fetchall()
    finally:
        await conn.close()
    return [_row_normalize(r) for r in rows]


def _row_normalize(row: dict | None) -> dict | None:
    if row is None:
        return None
    out = dict(row)
    for key in ("states", "scraped_cities", "query_variants", "zoom_levels"):
        val = out.get(key)
        if isinstance(val, str):
            try:
                out[key] = json.loads(val)
            except Exception:
                out[key] = []
        elif val is None:
            out[key] = []
    for key in ("created_at", "started_at", "completed_at"):
        v = out.get(key)
        if isinstance(v, datetime):
            if v.tzinfo is None:
                v = v.replace(tzinfo=timezone.utc)
            out[key] = v.isoformat()
    return out


# ---------------------------------------------------------------------------
# Users / auth
#
# Passwords are stored as pbkdf2_sha256 hashes via the stdlib only (no extra
# dependency). Format: "pbkdf2_sha256$<iters>$<salt_b64>$<hash_b64>".
# ---------------------------------------------------------------------------

_PBKDF2_ITERS = 200_000


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, _PBKDF2_ITERS)
    return "pbkdf2_sha256${}${}${}".format(
        _PBKDF2_ITERS,
        base64.b64encode(salt).decode("ascii"),
        base64.b64encode(dk).decode("ascii"),
    )


def verify_password(password: str, stored: str) -> bool:
    try:
        algo, iters_s, salt_b64, hash_b64 = (stored or "").split("$")
        if algo != "pbkdf2_sha256":
            return False
        salt = base64.b64decode(salt_b64)
        expected = base64.b64decode(hash_b64)
        dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, int(iters_s))
        return hmac.compare_digest(dk, expected)
    except Exception:
        return False


def _user_public(row: dict | None) -> dict | None:
    """Strip the password hash and normalize timestamps for any user dict
    that leaves this module."""
    if not row:
        return None
    out = dict(row)
    out.pop("password_hash", None)
    v = out.get("created_at")
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        out["created_at"] = v.isoformat()
    return out


async def create_user(email: str, name: str, password: str, role: str = "member") -> Optional[dict]:
    user_id = uuid.uuid4().hex
    email = (email or "").strip().lower()
    role = role if role in ("admin", "member") else "member"
    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "INSERT INTO users (id, email, name, password_hash, role, active) "
                "VALUES (%s, %s, %s, %s, %s, TRUE) RETURNING *",
                (user_id, email, name or "", hash_password(password), role),
            )
            row = await cur.fetchone()
        await conn.commit()
    finally:
        await conn.close()
    return _user_public(row)


async def get_user_by_email(email: str) -> Optional[dict]:
    """Returns the raw row INCLUDING password_hash — for internal verify only.
    Never hand this dict to a template or response."""
    email = (email or "").strip().lower()
    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM users WHERE email = %s", (email,))
            row = await cur.fetchone()
    finally:
        await conn.close()
    return dict(row) if row else None


async def verify_user(email: str, password: str) -> Optional[dict]:
    row = await get_user_by_email(email)
    if not row or not row.get("active"):
        return None
    if not verify_password(password, row.get("password_hash") or ""):
        return None
    return _user_public(row)


async def list_users() -> list[dict]:
    conn = await _async_conn()
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT * FROM users ORDER BY created_at ASC")
            rows = await cur.fetchall()
    finally:
        await conn.close()
    return [_user_public(r) for r in rows]


async def set_user_active(user_id: str, active: bool) -> None:
    conn = await _async_conn()
    try:
        async with conn.cursor() as cur:
            await cur.execute(
                "UPDATE users SET active = %s WHERE id = %s", (bool(active), user_id)
            )
        await conn.commit()
    finally:
        await conn.close()


async def delete_user(user_id: str) -> None:
    conn = await _async_conn()
    try:
        async with conn.cursor() as cur:
            await cur.execute("DELETE FROM users WHERE id = %s", (user_id,))
        await conn.commit()
    finally:
        await conn.close()


async def ensure_admin(email: str, password: Optional[str] = None, name: str = "Admin") -> Optional[str]:
    """Bootstrap or refresh the admin account on startup.

    * password provided (ADMIN_PASSWORD env): upsert — create the admin if
      missing, else reset its password/role/active. Makes env the source of
      truth so credentials can be rotated by redeploying.
    * password absent and admin missing: generate a random password, create the
      account, and print the password to stderr (Railway logs — never chat) so
      first-boot login is possible. Set ADMIN_PASSWORD to take control.
    * password absent and admin exists: no-op.
    """
    email = (email or "").strip().lower()
    if not email:
        return None
    existing = await get_user_by_email(email)
    if password:
        if existing:
            conn = await _async_conn()
            try:
                async with conn.cursor() as cur:
                    await cur.execute(
                        "UPDATE users SET password_hash = %s, role = 'admin', "
                        "active = TRUE WHERE id = %s",
                        (hash_password(password), existing["id"]),
                    )
                await conn.commit()
            finally:
                await conn.close()
        else:
            await create_user(email, name, password, role="admin")
        return email
    if existing:
        return email
    import sys as _sys
    generated = secrets.token_urlsafe(12)
    await create_user(email, name, generated, role="admin")
    print(f"[auth] Bootstrapped admin {email} with generated password: {generated}",
          file=_sys.stderr)
    print("[auth] Set ADMIN_PASSWORD env to control this and rotate it.",
          file=_sys.stderr)
    return email
