"""Generic URL target extraction and stable source keys for batched tasks."""

from __future__ import annotations

import re
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

URL_RE = re.compile(r"https?://[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+")
TRAILING_PUNCT = ".,;:!?)]}>，。；：！？）】」』\"'"
X_STATUS_RE = re.compile(
    r"^https?://(?:www\.|mobile\.)?(?:x|twitter)\.com/([^/]+)/status/(\d+)", re.IGNORECASE
)
TRACKING_KEYS = {"fbclid", "gclid", "igshid", "mc_cid", "mc_eid", "ref_src", "ref_url"}


def extract_urls(text: str) -> list[str]:
    urls: list[str] = []
    for match in URL_RE.findall(text or ""):
        cleaned = match.rstrip(TRAILING_PUNCT)
        if cleaned and cleaned not in urls:
            urls.append(cleaned)
    return urls


def normalize_source_key(url: str) -> str:
    """Stable identity for duplicate and in-batch dedupe checks."""
    url = (url or "").strip()
    x_match = X_STATUS_RE.match(url)
    if x_match:
        return f"x:{x_match.group(1).lower()}:{x_match.group(2)}"
    try:
        parts = urlsplit(url)
    except Exception:
        return url.rstrip("/")
    query = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        lowered = key.lower()
        if lowered in TRACKING_KEYS or lowered.startswith("utm_"):
            continue
        query.append((key, value))
    query.sort()
    host = (parts.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    path = parts.path.rstrip("/") or "/"
    return urlunsplit((parts.scheme.lower() or "https", host, path, urlencode(query), ""))


def unique_targets(text: str) -> list[dict[str, str]]:
    """Extract URLs and collapse aliases of the same normalized source."""
    targets: list[dict[str, str]] = []
    seen: set[str] = set()
    for url in extract_urls(text):
        key = normalize_source_key(url)
        if key in seen:
            continue
        seen.add(key)
        targets.append({"url": url, "source_key": key})
    return targets
