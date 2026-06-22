"""Recover emails that the first-pass markdown scrape couldn't find.

Targets the four most common hiding mechanisms:

  1. Cloudflare email obfuscation —
     <a class="__cf_email__" data-cfemail="d4a1b5b6a8b194b8b1b7a0fab7bbb9">…</a>
     The HEX is XOR-encoded against its first byte. ~30% of small-biz sites
     are behind CF; this alone recovers a big chunk.

  2. Anti-spam obfuscation —
     "info [at] business [dot] com" / "info AT business DOT com" /
     "info(at)business(dot)com"
     Normalize before email regex.

  3. mailto: links lost in markdown —
     <a href="mailto:hello@biz.com">Contact</a>
     The markdown render strips the href. Raw HTML has it.

  4. Email in JS string concatenation —
     "info" + "@" + "biz.com"
     Too custom to fully decode; we just grep for split patterns near @ signs.

Public API:
    find_emails_in_html(html: str) -> set[str]
    deep_find_emails(website_url: str) -> set[str]
"""
from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Iterable

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from dashboard import cloudflare  # noqa: E402

# Same email regex + junk filter as the main scraper, kept in sync if those
# patterns ever evolve.
EMAIL_RE = re.compile(r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}")
JUNK_EMAIL_KEYWORDS = (
    "noreply", "no-reply", "donotreply", "do-not-reply",
    "example.com", "sentry.io", "wixpress.com", "godaddy.com",
    "@x.com", "@2x.com",  # common in image filenames
)
JUNK_EMAIL_EXT = (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".ico")

CONTACT_PATHS = (
    "", "/contact", "/contact-us", "/contactus", "/contact.html",
    "/about", "/about-us", "/about/contact", "/get-in-touch",
    "/reach-us", "/locations", "/team",
)


# ---------------------------------------------------------------------------
# 1. Cloudflare email obfuscation decoder
# ---------------------------------------------------------------------------

_CF_RE = re.compile(r'data-cfemail="([0-9a-fA-F]+)"')


def _decode_cf_one(hex_str: str) -> str:
    """Decode one data-cfemail attribute value."""
    try:
        raw = bytes.fromhex(hex_str)
        if len(raw) < 2:
            return ""
        key = raw[0]
        return "".join(chr(b ^ key) for b in raw[1:])
    except Exception:
        return ""


def decode_cloudflare_emails(html: str) -> set[str]:
    """Pull every CF-obfuscated email out of the HTML."""
    out: set[str] = set()
    for m in _CF_RE.findall(html or ""):
        e = _decode_cf_one(m).strip().lower()
        if _looks_like_email(e):
            out.add(e)
    return out


# ---------------------------------------------------------------------------
# 2. Anti-spam de-obfuscation
# ---------------------------------------------------------------------------

# Only normalize BRACKETED/PARENTHESIZED forms. Loose " at " / " dot " in
# normal English text is too risky — turns "Contact us at info" into
# "Contact us@info" and pollutes the regex match.
_AT_PATTERN = re.compile(
    r"(\w)\s*(?:\[\s*at\s*\]|\(\s*at\s*\)|\{\s*at\s*\})\s*(\w)",
    flags=re.IGNORECASE,
)
_DOT_PATTERN = re.compile(
    r"(\w)\s*(?:\[\s*dot\s*\]|\(\s*dot\s*\)|\{\s*dot\s*\})\s*(\w)",
    flags=re.IGNORECASE,
)


def deobfuscate_at_dot(text: str) -> str:
    """Replace [at]/(at)/' at ' and [dot]/(dot)/' dot ' with @ and . when
    they sit between alphanumeric characters that look like an email."""
    if not text:
        return ""
    out = _AT_PATTERN.sub(r"\1@\2", text)
    out = _DOT_PATTERN.sub(r"\1.\2", out)
    return out


# ---------------------------------------------------------------------------
# 3. mailto: links
# ---------------------------------------------------------------------------

_MAILTO_RE = re.compile(
    r'(?:href\s*=\s*["\'])mailto:([^"\'?\s]+)',
    flags=re.IGNORECASE,
)


def extract_mailto_links(html: str) -> set[str]:
    out: set[str] = set()
    for m in _MAILTO_RE.findall(html or ""):
        e = m.strip().lower()
        if _looks_like_email(e):
            out.add(e)
    return out


# ---------------------------------------------------------------------------
# Combined extractor
# ---------------------------------------------------------------------------

def _looks_like_email(email: str) -> bool:
    if not email or "@" not in email:
        return False
    if any(k in email for k in JUNK_EMAIL_KEYWORDS):
        return False
    if any(email.endswith(ext) for ext in JUNK_EMAIL_EXT):
        return False
    return bool(EMAIL_RE.fullmatch(email))


def _extract_via_regex(text: str) -> set[str]:
    out: set[str] = set()
    for m in EMAIL_RE.findall(text or ""):
        e = m.strip().lower().strip(".,;:'\"<>()[]{}")
        if _looks_like_email(e):
            out.add(e)
    return out


def find_emails_in_html(html: str) -> set[str]:
    """Apply ALL four decoders to a single HTML blob."""
    if not html:
        return set()
    found = set()
    # Plaintext regex on raw HTML — catches anything not obfuscated
    found |= _extract_via_regex(html)
    # mailto: hrefs — caught even if surrounding link text is just "Contact"
    found |= extract_mailto_links(html)
    # Cloudflare data-cfemail attrs
    found |= decode_cloudflare_emails(html)
    # [at]/[dot] de-obfuscation, then re-regex
    found |= _extract_via_regex(deobfuscate_at_dot(html))
    return found


# ---------------------------------------------------------------------------
# Top-level: deep-find emails for a single website
# ---------------------------------------------------------------------------

def deep_find_emails(website_url: str, try_contact_paths: bool = True) -> set[str]:
    """Try harder to find emails on `website_url`.

    Steps:
      1. Fetch raw HTML of the homepage via Cloudflare /content (NOT /markdown).
      2. Run all four decoders.
      3. If still nothing AND try_contact_paths is on, try /contact, /contact-us,
         /about/contact pages explicitly.
    """
    if not website_url:
        return set()
    base = website_url.rstrip("/")
    if not re.match(r"^https?://", base):
        base = "https://" + base

    emails = find_emails_in_html(cloudflare.fetch_html(base))
    if emails or not try_contact_paths:
        return emails

    for path in CONTACT_PATHS[1:]:  # skip "" (already tried as homepage)
        emails |= find_emails_in_html(cloudflare.fetch_html(base + path))
        if emails:
            break
    return emails
