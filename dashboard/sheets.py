"""Google Drive + Sheets integration.

Credential loading is 3-tier:
  1. credentials.json on disk (local dev + VPS)
  2. GOOGLE_CREDENTIALS env var (Vercel / cloud)
  3. OAuth browser flow using client_secret.json (first-time setup)
"""
from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path
from typing import Any, Callable, Optional

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CREDENTIALS_PATH = PROJECT_ROOT / "credentials.json"
CLIENT_SECRET_PATH = PROJECT_ROOT / "client_secret.json"

SCOPES = [
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/spreadsheets",
]

ROLE_PREFIXES = {
    "info", "admin", "contact", "support", "sales", "hr", "billing",
    "marketing", "office", "hello", "team", "service", "help",
    "noreply", "no-reply", "press", "media", "careers", "jobs",
    "accounts", "accounting", "finance", "legal", "privacy",
    "abuse", "postmaster", "webmaster", "enquiries", "inquiries",
    "general", "reception", "frontdesk", "bookings", "schedule",
}


# ---------------------------------------------------------------------------
# Credentials
# ---------------------------------------------------------------------------

def _save_credentials(creds: Credentials) -> None:
    CREDENTIALS_PATH.write_text(creds.to_json())


def _get_credentials() -> Credentials:
    # 1. file on disk
    if CREDENTIALS_PATH.exists():
        creds = Credentials.from_authorized_user_file(str(CREDENTIALS_PATH), SCOPES)
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
            _save_credentials(creds)
        if creds and creds.valid:
            return creds

    # 2. env var (Vercel)
    env_blob = os.getenv("GOOGLE_CREDENTIALS")
    if env_blob:
        info = json.loads(env_blob)
        creds = Credentials.from_authorized_user_info(info, SCOPES)
        if creds.expired and creds.refresh_token:
            creds.refresh(Request())
        return creds

    # 3. OAuth browser flow
    if not CLIENT_SECRET_PATH.exists():
        raise RuntimeError(
            "No credentials available. Place client_secret.json at the project root "
            "to run the OAuth flow, or set GOOGLE_CREDENTIALS env var."
        )
    flow = InstalledAppFlow.from_client_secrets_file(str(CLIENT_SECRET_PATH), SCOPES)
    creds = flow.run_local_server(port=0)
    _save_credentials(creds)
    return creds


def _drive():
    return build("drive", "v3", credentials=_get_credentials(), cache_discovery=False)


def _sheets():
    return build("sheets", "v4", credentials=_get_credentials(), cache_discovery=False)


# ---------------------------------------------------------------------------
# Drive folders
# ---------------------------------------------------------------------------

def get_or_create_folder(folder_name: str) -> str:
    drv = _drive()
    safe = folder_name.replace("'", "\\'")
    q = (
        f"name = '{safe}' and mimeType = 'application/vnd.google-apps.folder' "
        f"and trashed = false"
    )
    results = drv.files().list(q=q, fields="files(id, name)").execute()
    items = results.get("files", [])
    if items:
        return items[0]["id"]
    file = drv.files().create(
        body={"name": folder_name, "mimeType": "application/vnd.google-apps.folder"},
        fields="id",
    ).execute()
    return file["id"]


# ---------------------------------------------------------------------------
# Filters
# ---------------------------------------------------------------------------

_FAKE_PATTERNS = (
    r"^yourname@", r"^your\.name@", r"^name@", r"^email@", r"^you@",
    r"@example\.com$", r"@yourdomain", r"@domain\.com$",
    r"^test@", r"^demo@",
)
_FAKE_RE = re.compile("|".join(_FAKE_PATTERNS), re.IGNORECASE)


def is_fake_email(email: str) -> bool:
    e = (email or "").strip().lower()
    if not e or "@" not in e:
        return True
    return bool(_FAKE_RE.search(e))


def is_personal_email(email: str) -> bool:
    """Heuristic — is this email likely to belong to a person, not a role?

    Rules in order:
      1. If local part is a known role prefix (info@, sales@, etc.) → role.
      2. If local part is < 3 chars (e.g. "j@x.com", "js@x.com") → role.
         Genuine personal addresses essentially never have 1-2 char local
         parts, while corporate aliases ("hr", "pr", "qa", "ai") frequently do.
      3. If the first dot-separated segment is < 2 chars (e.g. "j.smith@") →
         likely initials, treat as role for cold-email safety.
      4. Otherwise personal.
    """
    e = (email or "").strip().lower()
    if "@" not in e:
        return False
    local = e.split("@", 1)[0]
    if not local or len(local) < 3:
        return False
    base = re.split(r"[._\-+]", local)[0]
    if base in ROLE_PREFIXES:
        return False
    # "j.smith" / "k.brown" — first segment too short to confidently call personal
    if len(base) < 2:
        return False
    return True


def _email_realness_score(email: str) -> tuple:
    """Sort key: lower = better for ranking emails per company."""
    e = email.lower()
    local = e.split("@", 1)[0] if "@" in e else e
    personal = 0 if is_personal_email(e) else 1
    no_digits = 0 if not re.search(r"\d", local) else 1
    return (personal, no_digits, -len(local))


# ---------------------------------------------------------------------------
# Sheet export
# ---------------------------------------------------------------------------

_HEADER_BASE = [
    "query", "name", "phone", "address", "review_count", "rating", "categories",
    "city", "state", "website", "domain", "email", "place_id",
]
_HEADER_VERIFY = ["mv_result", "mv_quality", "ov_result"]


def _move_to_folder(file_id: str, folder_id: str) -> None:
    drv = _drive()
    file = drv.files().get(fileId=file_id, fields="parents").execute()
    prev_parents = ",".join(file.get("parents", []))
    drv.files().update(
        fileId=file_id,
        addParents=folder_id,
        removeParents=prev_parents,
        fields="id, parents",
    ).execute()


def create_streaming_sheet(title: str, folder_id: str, columns: list[str]) -> tuple[str, str]:
    """Create an empty sheet with only the header row, move to folder, and
    return (url, sheet_id). Designed for streaming use — `append_rows()`
    pushes new business rows to it as the scrape discovers them, so the
    user can sort/filter/use the sheet while the scrape is still running.
    """
    sheets = _sheets()
    spreadsheet = _execute_with_retry(sheets.spreadsheets().create(
        body={"properties": {"title": title}},
        fields="spreadsheetId,spreadsheetUrl,sheets.properties",
    ))
    sheet_id = spreadsheet["spreadsheetId"]
    url = spreadsheet["spreadsheetUrl"]
    first_sheet_id = spreadsheet["sheets"][0]["properties"]["sheetId"]

    if folder_id:
        _move_to_folder(sheet_id, folder_id)

    _execute_with_retry(sheets.spreadsheets().values().update(
        spreadsheetId=sheet_id, range="A1", valueInputOption="RAW",
        body={"values": [columns]},
    ))

    # Bold + dark the header row, auto-size columns
    try:
        _execute_with_retry(sheets.spreadsheets().batchUpdate(
            spreadsheetId=sheet_id,
            body={"requests": [{
                "repeatCell": {
                    "range": {"sheetId": first_sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                    "cell": {"userEnteredFormat": {
                        "backgroundColor": {"red": 0.12, "green": 0.13, "blue": 0.16},
                        "textFormat": {
                            "bold": True,
                            "foregroundColor": {"red": 0.95, "green": 0.95, "blue": 0.95},
                        },
                    }},
                    "fields": "userEnteredFormat(backgroundColor,textFormat)",
                },
            }, {
                "autoResizeDimensions": {
                    "dimensions": {
                        "sheetId": first_sheet_id, "dimension": "COLUMNS",
                        "startIndex": 0, "endIndex": len(columns),
                    },
                },
            }]},
        ))
    except HttpError:
        pass

    return url, sheet_id


def append_rows(sheet_id: str, rows: list[dict], columns: list[str]) -> None:
    """Append rows to a streaming sheet. Skips fake-placeholder emails.
    Safe to call repeatedly — Google's append API finds the next empty row.
    """
    if not rows:
        return
    sheets = _sheets()
    values = []
    for r in rows:
        email = (r.get("email") or "").strip()
        if email and is_fake_email(email):
            continue
        values.append([_cell(r.get(col)) for col in columns])
    if not values:
        return
    _execute_with_retry(sheets.spreadsheets().values().append(
        spreadsheetId=sheet_id,
        range="A1",
        valueInputOption="RAW",
        insertDataOption="INSERT_ROWS",
        body={"values": values},
    ))


def _execute_with_retry(request, attempts: int = 5):
    """Execute a googleapiclient request with exponential backoff on 429/5xx.

    Google Sheets API enforces 60 writes/min/user. At scale (10K+ row exports
    that chunk into many writes) we will hit that limit. Without retry the
    write fails permanently and the whole sheet export errors.
    """
    last_exc: Exception | None = None
    for attempt in range(attempts):
        try:
            return request.execute()
        except HttpError as exc:
            status = getattr(getattr(exc, "resp", None), "status", None)
            if status not in (403, 429, 500, 502, 503, 504):
                raise
            last_exc = exc
            # Exponential backoff: 1s, 2s, 4s, 8s, 16s. Google's recommendation.
            time.sleep(2 ** attempt)
    if last_exc:
        raise last_exc


def _build_header(leads: list[dict]) -> list[str]:
    header = list(_HEADER_BASE)
    if leads and any("mv_result" in lead for lead in leads):
        header += _HEADER_VERIFY
    return header


def export_to_sheet(leads: list[dict], title: str, folder_id: str) -> tuple[str, str]:
    """Create a new spreadsheet, populate it, move into folder, format."""
    if not leads:
        leads = []

    sheets = _sheets()
    drv = _drive()

    spreadsheet = sheets.spreadsheets().create(
        body={"properties": {"title": title}},
        fields="spreadsheetId,spreadsheetUrl,sheets.properties",
    ).execute()
    sheet_id = spreadsheet["spreadsheetId"]
    url = spreadsheet["spreadsheetUrl"]
    first_sheet_id = spreadsheet["sheets"][0]["properties"]["sheetId"]

    if folder_id:
        _move_to_folder(sheet_id, folder_id)

    header = _build_header(leads)
    rows = [header]
    for lead in leads:
        email = (lead.get("email") or "").strip()
        # Drop only PLACEHOLDER emails (yourname@, example.com, etc.) —
        # businesses without an email at all are kept because they still
        # have phone + address, which makes them valid leads.
        if email and is_fake_email(email):
            continue
        rows.append([_cell(lead.get(col)) for col in header])

    # Chunked write — Google's per-request payload limit and write-rate quota
    # both bite on single big updates. 1000 rows per write keeps each call
    # under ~500KB and well under the rate limit when combined with retry.
    CHUNK = 1000
    for start in range(0, len(rows), CHUNK):
        chunk = rows[start:start + CHUNK]
        # A1, A1001, A2001... — sheets accept this as the top-left cell of
        # the chunk; Google fills downward.
        cell = f"A{start + 1}"
        _execute_with_retry(
            sheets.spreadsheets().values().update(
                spreadsheetId=sheet_id,
                range=cell,
                valueInputOption="RAW",
                body={"values": chunk},
            )
        )

    requests_body = [
        {
            "repeatCell": {
                "range": {
                    "sheetId": first_sheet_id, "startRowIndex": 0, "endRowIndex": 1,
                },
                "cell": {
                    "userEnteredFormat": {
                        "backgroundColor": {"red": 0.12, "green": 0.13, "blue": 0.16},
                        "textFormat": {
                            "bold": True,
                            "foregroundColor": {"red": 0.95, "green": 0.95, "blue": 0.95},
                        },
                    },
                },
                "fields": "userEnteredFormat(backgroundColor,textFormat)",
            },
        },
        {
            "autoResizeDimensions": {
                "dimensions": {
                    "sheetId": first_sheet_id,
                    "dimension": "COLUMNS",
                    "startIndex": 0,
                    "endIndex": len(header),
                },
            },
        },
    ]
    try:
        sheets.spreadsheets().batchUpdate(
            spreadsheetId=sheet_id, body={"requests": requests_body}
        ).execute()
    except HttpError:
        pass

    return url, sheet_id


def _cell(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, (list, dict)):
        return json.dumps(value)
    return value


# ---------------------------------------------------------------------------
# Reading sheets back
# ---------------------------------------------------------------------------

def count_sheet_stats(sheet_id: str) -> dict:
    """Live counts straight from the sheet — leads, emails, phones, websites.

    Reads the whole sheet (paginated by read_sheet_leads). Cheap for our scale
    (< 100K rows). For repeated calls, the app.py layer wraps this in a 30s
    in-memory cache so the dashboard doesn't hit Google's API every refresh.
    """
    if not sheet_id:
        return {"leads": 0, "emails": 0, "phones": 0, "websites": 0}
    try:
        rows = read_sheet_leads(sheet_id)
    except Exception:
        return {"leads": 0, "emails": 0, "phones": 0, "websites": 0,
                "error": "could not read sheet"}
    leads = len(rows)
    emails = sum(1 for r in rows if (r.get("email") or "").strip())
    phones = sum(1 for r in rows if (r.get("phone") or "").strip())
    websites = sum(1 for r in rows if (r.get("website") or "").strip())
    return {
        "leads": leads,
        "emails": emails,
        "phones": phones,
        "websites": websites,
    }


def read_sheet_leads(sheet_id: str) -> list[dict]:
    """Read every row from a sheet, paginated. The old fixed 'A1:Z100000'
    range silently truncated sheets above 100K rows (a real risk once we
    start running full-US scrapes).
    """
    sheets = _sheets()
    out: list[dict] = []
    header: list[str] | None = None
    BATCH = 50000  # rows per fetch — safely under Sheets' per-request limit

    start = 1
    while True:
        end = start + BATCH - 1
        result = _execute_with_retry(
            sheets.spreadsheets().values().get(
                spreadsheetId=sheet_id, range=f"A{start}:ZZ{end}",
            )
        )
        values = result.get("values", []) if result else []
        if not values:
            break
        # First batch's first row is the header
        if header is None:
            header = values[0]
            data_rows = values[1:]
        else:
            data_rows = values
        for row in data_rows:
            out.append({
                header[i]: (row[i] if i < len(row) else "")
                for i in range(len(header))
            })
        # If we got fewer rows than asked for, we've hit the end
        if len(values) < BATCH:
            break
        start = end + 1
    return out


# ---------------------------------------------------------------------------
# Filter + export
# ---------------------------------------------------------------------------

def filter_and_export(
    sheet_id: str,
    client: dict,
    query: str,
    max_per_company: int,
    personal_only: bool,
    verify: bool,
    destination_folder: str,
    progress_callback: Optional[Callable[[str, int], None]] = None,
) -> tuple[str, str]:
    """Read source sheet, filter, optionally verify, export to a new sheet."""

    def _progress(msg: str, pct: int) -> None:
        if progress_callback:
            try:
                progress_callback(msg, pct)
            except Exception:
                pass

    _progress("Reading source sheet", 2)
    leads = read_sheet_leads(sheet_id)

    # Drop fakes / blanks
    leads = [
        L for L in leads
        if L.get("email") and not is_fake_email(L["email"])
    ]

    if personal_only:
        leads = [L for L in leads if is_personal_email(L["email"])]

    # Cap emails per domain
    if max_per_company and max_per_company > 0:
        grouped: dict[str, list[dict]] = {}
        for L in leads:
            grouped.setdefault((L.get("domain") or L.get("email", "").split("@")[-1]), []).append(L)
        capped: list[dict] = []
        for domain, group in grouped.items():
            group.sort(key=lambda L: _email_realness_score(L["email"]))
            capped.extend(group[:max_per_company])
        leads = capped

    _progress(f"{len(leads)} leads after filtering", 10)

    if verify and leads:
        try:
            from dashboard.verify import verify_leads
            leads = verify_leads(leads, progress_callback=progress_callback)
            # Apply keep/drop on verification results
            kept: list[dict] = []
            for L in leads:
                mv = (L.get("mv_result") or "").lower()
                ov = (L.get("ov_result") or "").lower()
                if mv == "ok":
                    kept.append(L)
                elif mv == "catch_all" and ov == "deliverable":
                    kept.append(L)
            leads = kept
            _progress(f"{len(leads)} leads after verification", 90)
        except Exception as exc:
            _progress(f"Verification failed: {exc}", 85)

    # Pick destination folder
    if not destination_folder:
        folder_name = client.get("filtered_drive_folder_name") or "Filtered Leads"
        folder_id = get_or_create_folder(folder_name)
    else:
        folder_id = get_or_create_folder(destination_folder)

    title = f"{query} — filtered — {time.strftime('%Y-%m-%d %H:%M')}"
    _progress("Exporting filtered sheet", 95)
    url, new_id = export_to_sheet(leads, title, folder_id)
    _progress("done", 100)
    return url, new_id
