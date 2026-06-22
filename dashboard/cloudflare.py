"""Cloudflare Browser Rendering REST client for email/website enrichment.

Milad's pattern is intentionally simple: try `/markdown` first, then use
`/crawl` only when the single-page result is too thin for downstream AI.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse, urlunparse

import requests

Source = Literal["cache", "markdown", "crawl"]

API_BASE = "https://api.cloudflare.com/client/v4/accounts"
DEFAULT_CACHE_PATH = Path(__file__).resolve().parents[1] / ".cache" / "cloudflare_scrapes.sqlite3"
TERMINAL_CRAWL_STATUSES = {
    "completed",
    "errored",
    "cancelled_due_to_timeout",
    "cancelled_due_to_limits",
    "cancelled_by_user",
}


@dataclass(frozen=True)
class PageResult:
    url: str
    title: str
    markdown: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class MarkdownResult:
    url: str
    markdown: str
    word_count: int
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class CrawlResult:
    url: str
    job_id: str | None
    status: str
    markdown: str
    word_count: int
    pages: list[PageResult] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "url": self.url,
            "job_id": self.job_id,
            "status": self.status,
            "markdown": self.markdown,
            "word_count": self.word_count,
            "pages": [page.to_dict() for page in self.pages],
            "errors": self.errors,
        }


@dataclass(frozen=True)
class ScrapeResult:
    url: str
    source: Source
    markdown: str
    word_count: int
    pages: list[PageResult] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "url": self.url,
            "source": self.source,
            "markdown": self.markdown,
            "word_count": self.word_count,
            "pages": [page.to_dict() for page in self.pages],
            "errors": self.errors,
        }


def is_configured() -> bool:
    """True when CF account id + token are present in env. Callers use this
    to decide whether to short-circuit to a no-network fallback path."""
    return bool(os.environ.get("CLOUDFLARE_ACCOUNT_ID")) and bool(
        os.environ.get("CLOUDFLARE_API_TOKEN")
    )


def scrape_url(
    url: str,
    min_words: int = 250,
    cache_ttl_days: int = 30,
    cache_path: str | None = None,
) -> ScrapeResult:
    """Scrape one URL, using SQLite cache and `/crawl` fallback for thin pages."""

    normalized_url = normalize_url(url)
    resolved_cache_path = Path(cache_path) if cache_path else DEFAULT_CACHE_PATH

    cached = _read_cache(resolved_cache_path, normalized_url, cache_ttl_days)
    if cached:
        return cached

    markdown_result = fetch_markdown(normalized_url)
    if markdown_result.word_count >= min_words:
        result = ScrapeResult(
            url=normalized_url,
            source="markdown",
            markdown=markdown_result.markdown,
            word_count=markdown_result.word_count,
            pages=[PageResult(url=normalized_url, title="", markdown=markdown_result.markdown)],
            errors=markdown_result.errors,
        )
        _write_cache(resolved_cache_path, result)
        return result

    crawl_result = crawl_site(normalized_url)
    errors = [*markdown_result.errors, *crawl_result.errors]
    if markdown_result.markdown and crawl_result.word_count < markdown_result.word_count:
        result = ScrapeResult(
            url=normalized_url,
            source="markdown",
            markdown=markdown_result.markdown,
            word_count=markdown_result.word_count,
            pages=[PageResult(url=normalized_url, title="", markdown=markdown_result.markdown)],
            errors=[*errors, "Crawl returned less usable content than /markdown."],
        )
    else:
        result = ScrapeResult(
            url=normalized_url,
            source="crawl",
            markdown=crawl_result.markdown,
            word_count=crawl_result.word_count,
            pages=crawl_result.pages,
            errors=errors,
        )

    if result.markdown:
        _write_cache(resolved_cache_path, result)

    return result


def fetch_markdown(url: str) -> MarkdownResult:
    """Fetch a single rendered page as markdown via Cloudflare `/markdown`."""

    normalized_url = normalize_url(url)
    data = _cloudflare_post("markdown", {"url": normalized_url})
    markdown = _extract_markdown_result(data.get("result"))
    errors = _extract_errors(data)

    return MarkdownResult(
        url=normalized_url,
        markdown=markdown,
        word_count=count_words(markdown),
        errors=errors,
    )


def fetch_html(url: str) -> str:
    """Fetch a single rendered page as raw HTML via Cloudflare `/content`.

    Returns the full DOM after JS execution — preserves mailto: links,
    `data-cfemail` obfuscation attrs, and inline scripts that markdown strips.
    Use this when /markdown didn't yield an email but the site is likely to
    have one hidden in the HTML (CF-obfuscated, mailto:, etc.).
    """
    normalized_url = normalize_url(url)
    try:
        data = _cloudflare_post("content", {"url": normalized_url})
    except RuntimeError:
        return ""
    result = data.get("result")
    if isinstance(result, str):
        return result
    if isinstance(result, dict):
        return result.get("html") or result.get("content") or ""
    return ""


def crawl_site(url: str, limit: int = 5, depth: int = 1) -> CrawlResult:
    """Run Cloudflare `/crawl`, poll it, and combine completed markdown records."""

    normalized_url = normalize_url(url)
    try:
        started = _cloudflare_post(
            "crawl",
            {
                "url": normalized_url,
                "formats": ["markdown"],
                "render": True,
                "limit": limit,
                "depth": depth,
                "source": "links",
                "crawlPurposes": ["search", "ai-input"],
            },
        )
    except RuntimeError as exc:
        return CrawlResult(
            url=normalized_url,
            job_id=None,
            status="errored",
            markdown="",
            word_count=0,
            pages=[],
            errors=[str(exc)],
        )
    errors = _extract_errors(started)
    job_id = started.get("result") if isinstance(started.get("result"), str) else None
    if not job_id:
        return CrawlResult(
            url=normalized_url,
            job_id=None,
            status="errored",
            markdown="",
            word_count=0,
            pages=[],
            errors=[*errors, "Cloudflare did not return a crawl job id."],
        )

    try:
        final = _wait_for_crawl(job_id)
    except TimeoutError as exc:
        return CrawlResult(
            url=normalized_url,
            job_id=job_id,
            status="timeout",
            markdown="",
            word_count=0,
            pages=[],
            errors=[*errors, str(exc)],
        )
    final_result = final.get("result") if isinstance(final.get("result"), dict) else {}
    status = str(final_result.get("status") or "unknown")
    errors.extend(_extract_errors(final))

    pages = _pages_from_crawl_records(final_result.get("records"))
    markdown = _join_page_markdown(pages)

    return CrawlResult(
        url=normalized_url,
        job_id=job_id,
        status=status,
        markdown=markdown,
        word_count=count_words(markdown),
        pages=pages,
        errors=errors,
    )


def normalize_url(url: str) -> str:
    """Normalize user-entered URLs to a stable cache key."""

    raw = url.strip()
    if not raw:
        raise ValueError("URL is required.")

    if not re.match(r"^https?://", raw, flags=re.IGNORECASE):
        raw = f"https://{raw}"

    parsed = urlparse(raw)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("URL must use http or https.")
    if not parsed.netloc:
        raise ValueError("URL must include a host.")

    host = parsed.netloc.lower()
    path = parsed.path or "/"
    if path != "/":
        path = path.rstrip("/")

    return urlunparse((parsed.scheme.lower(), host, path, "", parsed.query, ""))


def count_words(text: str) -> int:
    return len(re.findall(r"\b[\w'-]+\b", text))


def _wait_for_crawl(job_id: str, max_attempts: int = 10, delay_seconds: float = 4.0) -> dict[str, Any]:
    # Capped at ~40s/site (was 5 min). A crawl that hasn't finished by then is
    # almost always a stuck/slow site — abandoning it keeps the per-city
    # pipeline flowing so checkpoints fire, the worker never looks "hung", and
    # pause/cancel stay responsive. Worst case we miss emails on a few slow
    # sites; the lead is still captured (just without an email).
    final: dict[str, Any] | None = None

    for _ in range(max_attempts):
        data = _cloudflare_get(f"crawl/{job_id}?limit=1")
        result = data.get("result") if isinstance(data.get("result"), dict) else {}
        status = result.get("status")
        final = data
        if status in TERMINAL_CRAWL_STATUSES:
            return _cloudflare_get(f"crawl/{job_id}?status=completed")
        time.sleep(delay_seconds)

    raise TimeoutError(f"Crawl job {job_id} did not complete within timeout.")


def _cloudflare_post(path: str, payload: dict[str, Any]) -> dict[str, Any]:
    return _cloudflare_request("POST", path, json_payload=payload)


def _cloudflare_get(path: str) -> dict[str, Any]:
    return _cloudflare_request("GET", path)


def _cloudflare_request(method: str, path: str, json_payload: dict[str, Any] | None = None) -> dict[str, Any]:
    account_id = _required_env("CLOUDFLARE_ACCOUNT_ID")
    api_token = _required_env("CLOUDFLARE_API_TOKEN")
    url = f"{API_BASE}/{account_id}/browser-rendering/{path}"

    last_detail = ""
    for attempt in range(5):
        response = requests.request(
            method,
            url,
            headers={
                "Authorization": f"Bearer {api_token}",
                "Content-Type": "application/json",
            },
            json=json_payload,
            timeout=60,
        )

        try:
            data = response.json()
        except ValueError as exc:
            raise RuntimeError(f"Cloudflare returned non-JSON response with status {response.status_code}.") from exc

        if response.ok and data.get("success", False):
            return data

        errors = _extract_errors(data)
        last_detail = "; ".join(errors) if errors else response.text[:500]
        if response.status_code == 429 or "rate limit" in last_detail.lower():
            retry_after = _retry_after_seconds(response.headers.get("Retry-After"))
            time.sleep(retry_after if retry_after is not None else min(2**attempt, 12))
            continue

        raise RuntimeError(f"Cloudflare {method} {path} failed: {last_detail}")

    raise RuntimeError(f"Cloudflare {method} {path} failed after retries: {last_detail}")


def _retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(float(value), 0)
    except ValueError:
        return None


def _required_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _extract_markdown_result(result: Any) -> str:
    if isinstance(result, str):
        return result
    if isinstance(result, dict):
        markdown = result.get("markdown")
        return markdown if isinstance(markdown, str) else ""
    return ""


def _pages_from_crawl_records(records: Any) -> list[PageResult]:
    if not isinstance(records, list):
        return []

    pages: list[PageResult] = []
    for record in records:
        if not isinstance(record, dict) or record.get("status") != "completed":
            continue

        markdown = record.get("markdown")
        if not isinstance(markdown, str) or not markdown.strip():
            continue

        metadata = record.get("metadata") if isinstance(record.get("metadata"), dict) else {}
        page_url = metadata.get("url") or record.get("url") or ""
        title = metadata.get("title") or ""
        pages.append(PageResult(url=str(page_url), title=str(title), markdown=markdown.strip()))

    return pages


def _join_page_markdown(pages: list[PageResult]) -> str:
    chunks = []
    for page in pages:
        heading = f"# {page.title}\n\n" if page.title else ""
        chunks.append(f"{heading}{page.markdown}".strip())
    return "\n\n---\n\n".join(chunks)


def _extract_errors(data: dict[str, Any]) -> list[str]:
    raw_errors = data.get("errors")
    if not isinstance(raw_errors, list):
        return []

    errors: list[str] = []
    for error in raw_errors:
        if isinstance(error, dict):
            message = error.get("message") or error.get("code") or str(error)
            errors.append(str(message))
        else:
            errors.append(str(error))
    return errors


def _connect_cache(cache_path: Path) -> sqlite3.Connection:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(cache_path)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS scrapes (
            url TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            markdown TEXT NOT NULL,
            word_count INTEGER NOT NULL,
            pages_json TEXT NOT NULL,
            errors_json TEXT NOT NULL,
            fetched_at TEXT NOT NULL
        )
        """
    )
    return connection


def _read_cache(cache_path: Path, url: str, ttl_days: int) -> ScrapeResult | None:
    if ttl_days <= 0 or not cache_path.exists():
        return None

    with _connect_cache(cache_path) as connection:
        row = connection.execute(
            """
            SELECT source, markdown, word_count, pages_json, errors_json, fetched_at
            FROM scrapes
            WHERE url = ?
            """,
            (url,),
        ).fetchone()

    if not row:
        return None

    source, markdown, word_count, pages_json, errors_json, fetched_at = row
    fetched_dt = datetime.fromisoformat(str(fetched_at))
    if fetched_dt.tzinfo is None:
        fetched_dt = fetched_dt.replace(tzinfo=UTC)

    if datetime.now(UTC) - fetched_dt > timedelta(days=ttl_days):
        return None

    pages = [PageResult(**page) for page in json.loads(pages_json)]
    errors = [str(error) for error in json.loads(errors_json)]
    return ScrapeResult(
        url=url,
        source="cache",
        markdown=str(markdown),
        word_count=int(word_count),
        pages=pages,
        errors=errors,
    )


def _write_cache(cache_path: Path, result: ScrapeResult) -> None:
    with _connect_cache(cache_path) as connection:
        connection.execute(
            """
            INSERT INTO scrapes (url, source, markdown, word_count, pages_json, errors_json, fetched_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(url) DO UPDATE SET
                source = excluded.source,
                markdown = excluded.markdown,
                word_count = excluded.word_count,
                pages_json = excluded.pages_json,
                errors_json = excluded.errors_json,
                fetched_at = excluded.fetched_at
            """,
            (
                result.url,
                result.source,
                result.markdown,
                result.word_count,
                json.dumps([page.to_dict() for page in result.pages]),
                json.dumps(result.errors),
                datetime.now(UTC).isoformat(),
            ),
        )
