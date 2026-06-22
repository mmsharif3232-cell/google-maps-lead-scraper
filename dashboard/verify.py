"""Two-stage email verification.

Stage 1 — Million Verifier: sequential single-email checks (~66 req/s).
   Results: ok (keep), catch_all (Stage 2), invalid/unknown/spamtrap (drop).
Stage 2 — OmniVerifier: list-based catch-all workflow.
   Results: deliverable (keep), undeliverable/risky (drop).

The keep/drop logic is applied by sheets.filter_and_export() — verify_leads()
just enriches each lead dict with mv_result, mv_quality, and ov_result.
"""
from __future__ import annotations

import os
import time
from typing import Callable, Optional

import requests

MV_URL = "https://api.millionverifier.com/api/v3/"
OV_BASE = "https://api.omniverifier.com/v1"

ProgressCallback = Optional[Callable[[str, int], None]]


def _mv_key() -> str:
    key = os.getenv("MILLIONVERIFIER_API_KEY")
    if not key:
        raise RuntimeError("MILLIONVERIFIER_API_KEY missing")
    return key


def _ov_key() -> str:
    key = os.getenv("OMNIVERIFIER_API_KEY")
    if not key:
        raise RuntimeError("OMNIVERIFIER_API_KEY missing")
    return key


# ---------------------------------------------------------------------------
# Stage 1 — Million Verifier
# ---------------------------------------------------------------------------

def verify_email_mv(email: str) -> dict:
    try:
        resp = requests.get(
            MV_URL,
            params={"api": _mv_key(), "email": email, "timeout": 10},
            timeout=15,
        )
        resp.raise_for_status()
        return resp.json()
    except Exception as exc:
        return {"error": str(exc), "result": "unknown"}


def verify_emails_batch(
    emails: list[str],
    progress_callback: ProgressCallback = None,
) -> dict[str, dict]:
    out: dict[str, dict] = {}
    total = len(emails) or 1
    for i, email in enumerate(emails):
        out[email] = verify_email_mv(email)
        if progress_callback and i % 5 == 0:
            pct = int(80 * (i + 1) / total)
            try:
                progress_callback(f"Million Verifier {i+1}/{total}", pct)
            except Exception:
                pass
        time.sleep(0.015)  # ~66 req/s — safely below the 160/s limit
    if progress_callback:
        try:
            progress_callback("Million Verifier done", 80)
        except Exception:
            pass
    return out


# ---------------------------------------------------------------------------
# Stage 2 — OmniVerifier catch-all
# ---------------------------------------------------------------------------

def _ov_headers() -> dict:
    return {
        "Authorization": f"Bearer {_ov_key()}",
        "Content-Type": "application/json",
    }


def verify_catchalls_ov(emails: list[str]) -> dict[str, str]:
    if not emails:
        return {}

    try:
        r = requests.post(f"{OV_BASE}/validate/catchall/new",
                          headers=_ov_headers(), json={}, timeout=30)
        r.raise_for_status()
        list_id = (r.json().get("listId")
                   or r.json().get("list_id")
                   or r.json().get("id"))
        if not list_id:
            return {}

        # Add emails in batches of 10k
        for i in range(0, len(emails), 10000):
            batch = emails[i:i + 10000]
            requests.post(
                f"{OV_BASE}/validate/catchall/{list_id}/add",
                headers=_ov_headers(),
                json={"emails": batch}, timeout=60,
            ).raise_for_status()

        requests.post(
            f"{OV_BASE}/validate/catchall/{list_id}/start",
            headers=_ov_headers(), json={}, timeout=30,
        ).raise_for_status()

        # Poll until complete (timeout scales with size)
        timeout = min(max(len(emails) * 25, 30), 600)
        deadline = time.time() + timeout
        while time.time() < deadline:
            s = requests.get(
                f"{OV_BASE}/validate/catchall/{list_id}/status",
                headers=_ov_headers(), timeout=30,
            )
            status_payload = s.json()
            status = (status_payload.get("status") or "").lower()
            if status in ("complete", "completed", "done"):
                break
            time.sleep(5)
        else:
            return {}

        # Paginated results
        results: dict[str, str] = {}
        page = 1
        while True:
            rr = requests.get(
                f"{OV_BASE}/validate/catchall/list/{list_id}/results",
                headers=_ov_headers(),
                params={"page": page, "limit": 100}, timeout=60,
            )
            payload = rr.json()
            rows = payload.get("results") or payload.get("data") or []
            if not rows:
                break
            for row in rows:
                e = (row.get("email") or "").lower()
                status = (row.get("status") or row.get("result") or "").lower()
                if e:
                    results[e] = status
            if len(rows) < 100:
                break
            page += 1
        return results
    except Exception as exc:
        print(f"[ov] {exc}")
        return {}


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def verify_leads(
    leads: list[dict],
    progress_callback: ProgressCallback = None,
) -> list[dict]:
    emails = sorted({(L.get("email") or "").lower()
                     for L in leads if L.get("email")})
    if not emails:
        return leads

    mv_results = verify_emails_batch(emails, progress_callback=progress_callback)

    catchalls = [
        e for e, r in mv_results.items()
        if (r.get("result") or "").lower() == "catch_all"
    ]

    if progress_callback:
        try:
            progress_callback(f"Catch-all check for {len(catchalls)} emails", 85)
        except Exception:
            pass

    ov_results = verify_catchalls_ov(catchalls) if catchalls else {}

    for L in leads:
        e = (L.get("email") or "").lower()
        mv = mv_results.get(e) or {}
        L["mv_result"] = (mv.get("result") or "").lower()
        L["mv_quality"] = mv.get("quality") or ""
        L["ov_result"] = ov_results.get(e, "")
    return leads
