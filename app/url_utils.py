"""Facebook URL normalization and source type detection (Group, Page, Personal Profile)."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

FACEBOOK_HOSTS: set[str] = {
    "facebook.com",
    "www.facebook.com",
    "m.facebook.com",
    "mbasic.facebook.com",
    "web.facebook.com",
    "fb.com",
    "www.fb.com",
}

KEEP_QUERY_KEYS: set[str] = {"id", "story_fbid", "fbid", "q", "sorting_setting"}


def normalize_facebook_url(raw_url: str) -> str | None:
    """Normalize a Facebook URL and strip tracking query parameters."""
    if not raw_url or not isinstance(raw_url, str):
        return None
    candidate = raw_url.strip()
    if not candidate:
        return None
    if not candidate.startswith(("http://", "https://")):
        candidate = f"https://{candidate}"

    parsed = urlparse(candidate)
    host = parsed.netloc.lower().split(":")[0]
    if host not in FACEBOOK_HOSTS:
        return None

    path = re.sub(r"/+", "/", parsed.path or "/")
    if path != "/" and path.endswith("/"):
        path = path[:-1]

    qs = parse_qs(parsed.query, keep_blank_values=False)
    kept_params: dict[str, str] = {}
    for key in KEEP_QUERY_KEYS:
        if key in qs and qs[key]:
            kept_params[key] = qs[key][0]

    query = urlencode(kept_params) if kept_params else ""
    return urlunparse(("https", "www.facebook.com", path, "", query, ""))


def classify_facebook_url(raw_url: str) -> dict[str, Any] | None:
    """Normalize and classify a Facebook URL as 'group', 'page', or 'profile'."""
    normalized = normalize_facebook_url(raw_url)
    if not normalized:
        return None

    parsed = urlparse(normalized)
    path = parsed.path.strip("/")
    parts = [p for p in path.split("/") if p]
    qs = parse_qs(parsed.query)

    if not parts:
        return None

    first = parts[0].lower()

    if first == "groups" and len(parts) >= 2:
        return {
            "url": f"https://www.facebook.com/groups/{parts[1]}",
            "source_type": "group",
            "identifier": parts[1],
            "confidence": "high",
        }

    if first == "people" and len(parts) >= 2:
        ident = parts[2] if len(parts) >= 3 else parts[1]
        return {
            "url": normalized,
            "source_type": "profile",
            "identifier": ident,
            "confidence": "high",
        }

    if first == "profile.php":
        pid = (qs.get("id") or [""])[0]
        if not pid:
            return None
        return {
            "url": f"https://www.facebook.com/profile.php?id={pid}",
            "source_type": "profile",
            "identifier": pid,
            "confidence": "heuristic",
        }

    if first in {"pages", "pg"} and len(parts) >= 2:
        return {
            "url": normalized,
            "source_type": "page",
            "identifier": parts[-1],
            "confidence": "high",
        }

    # Vanity slug: e.g. /MILOVietnam or /nguyen.minh.anh
    slug = parts[0]
    if slug.lower() in {"watch", "marketplace", "events", "gaming", "stories", "reel", "reels", "search", "login", "checkpoint"}:
        return None

    # Heuristic: personal usernames often have dots like firstname.lastname or numeric suffixes
    looks_like_person = "." in slug and not any(
        token in slug.lower() for token in ("official", "vietnam", "vn", "shop", "store", "milk", "sua", "milo")
    )
    return {
        "url": f"https://www.facebook.com/{slug}",
        "source_type": "profile" if looks_like_person else "page",
        "identifier": slug,
        "confidence": "heuristic",
    }


def parse_multiple_urls(raw_text: str) -> tuple[list[dict[str, Any]], list[str]]:
    """Parse newline/comma/whitespace-separated Facebook URLs into classified targets and invalid entries."""
    if not raw_text:
        return [], []
    tokens = [t.strip() for t in re.split(r"[\r\n,;\s]+", raw_text) if t.strip()]
    targets: list[dict[str, Any]] = []
    invalid: list[str] = []
    seen_urls: set[str] = set()

    for token in tokens:
        classified = classify_facebook_url(token)
        if not classified:
            invalid.append(token)
            continue
        if classified["url"] not in seen_urls:
            seen_urls.add(classified["url"])
            targets.append(classified)
    return targets, invalid
