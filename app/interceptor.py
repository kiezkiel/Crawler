"""Facebook /api/graphql/ JSON payload parser (no fragile DOM scraping)."""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass(slots=True)
class ParsedGraphQLResult:
    posts: list[dict[str, Any]] = field(default_factory=list)
    comments: list[dict[str, Any]] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)
    group_privacy: str | None = None  # "public" | "private" | None
    detected_source_name: str | None = None
    detected_source_type: str | None = None  # "group" | "page" | "profile" | None


def parse_json_chunks(raw_text: str) -> list[dict[str, Any]]:
    """Parse standard JSON, anti-XSSI prefixed JSON, or NDJSON GraphQL payloads."""
    if not raw_text:
        return []
    cleaned = raw_text.strip()
    if cleaned.startswith("for (;;);"):
        cleaned = cleaned[len("for (;;);") :].lstrip()

    chunks: list[dict[str, Any]] = []
    try:
        parsed = json.loads(cleaned)
        if isinstance(parsed, dict):
            return [parsed]
        if isinstance(parsed, list):
            return [item for item in parsed if isinstance(item, dict)]
    except json.JSONDecodeError:
        pass

    for line in cleaned.splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("for (;;);"):
            line = line[len("for (;;);") :].lstrip()
        try:
            obj = json.loads(line)
            if isinstance(obj, dict):
                chunks.append(obj)
        except json.JSONDecodeError:
            continue
    return chunks


def _normalize_fb_url(url: str | None) -> str | None:
    if not url or not isinstance(url, str):
        return None
    url = url.strip()
    if not url:
        return None
    if url.startswith("/"):
        return f"https://www.facebook.com{url}"
    return url


def _epoch_to_iso(ts: Any) -> tuple[int | None, str | None]:
    if ts is None or isinstance(ts, bool):
        return None, None
    try:
        val = int(ts)
    except (TypeError, ValueError):
        return None, None
    if val <= 0:
        return None, None
    # Handle millisecond timestamps if encountered
    if val > 10_000_000_000:
        val //= 1000
    try:
        iso = datetime.fromtimestamp(val, tz=timezone.utc).isoformat()
        return val, iso
    except (OverflowError, OSError, ValueError):
        return None, None


def _decode_fb_id(raw_id: Any) -> str | None:
    if not raw_id or not isinstance(raw_id, str):
        return None
    if raw_id.isdigit():
        return raw_id
    try:
        padded = raw_id + "=" * (-len(raw_id) % 4)
        decoded = base64.b64decode(padded).decode("utf-8", errors="ignore")
        # Common Relay formats: "feedback:123456" or "S:_I123:456"
        if ":" in decoded:
            tail = decoded.split(":")[-1].strip()
            if tail and any(ch.isdigit() for ch in tail):
                return tail
    except Exception:
        pass
    return raw_id


def _first_non_empty(*values: Any) -> Any:
    for v in values:
        if v is not None and v != "":
            return v
    return None


def _dig(obj: Any, *keys: str) -> Any:
    cur = obj
    for k in keys:
        if isinstance(cur, dict) and k in cur:
            cur = cur[k]
        else:
            return None
    return cur


def _find_first_key_value(obj: Any, target_keys: set[str], max_depth: int = 8) -> Any:
    """Breadth-limited recursive lookup for the first non-None value matching target_keys."""
    if max_depth <= 0 or not isinstance(obj, (dict, list)):
        return None
    if isinstance(obj, dict):
        for key in target_keys:
            val = obj.get(key)
            if val is not None:
                return val
        for val in obj.values():
            if isinstance(val, (dict, list)):
                found = _find_first_key_value(val, target_keys, max_depth - 1)
                if found is not None:
                    return found
    elif isinstance(obj, list):
        for item in obj:
            found = _find_first_key_value(item, target_keys, max_depth - 1)
            if found is not None:
                return found
    return None


def _extract_count_from_feedback(feedback: Any, kind: str) -> int | None:
    if not isinstance(feedback, dict):
        return None
    if kind == "reaction":
        candidates = (
            _dig(feedback, "reaction_count", "count"),
            _dig(feedback, "reactors", "count"),
            _dig(feedback, "comet_ufi_summary_and_actions_renderer", "feedback", "reaction_count", "count"),
            _dig(feedback, "top_reactions", "summary", "total_count"),
        )
        for c in candidates:
            if isinstance(c, int):
                return c
        nested = _find_first_key_value(feedback, {"reaction_count"}, max_depth=6)
        if isinstance(nested, dict) and isinstance(nested.get("count"), int):
            return nested["count"]
    elif kind == "comment":
        candidates = (
            feedback.get("total_comment_count"),
            _dig(feedback, "comment_rendering_instance", "comments", "total_count"),
            _dig(feedback, "comments", "total_count"),
            _dig(feedback, "comment_count", "total_count"),
            _dig(feedback, "comet_ufi_summary_and_actions_renderer", "feedback", "comment_rendering_instance", "comments", "total_count"),
            _dig(feedback, "comet_ufi_summary_and_actions_renderer", "feedback", "total_comment_count"),
        )
        for c in candidates:
            if isinstance(c, int):
                return c
        nested = _find_first_key_value(feedback, {"total_comment_count"}, max_depth=6)
        if isinstance(nested, int):
            return nested
    elif kind == "share":
        candidates = (
            _dig(feedback, "share_count", "count"),
            _dig(feedback, "comet_ufi_summary_and_actions_renderer", "feedback", "share_count", "count"),
        )
        for c in candidates:
            if isinstance(c, int):
                return c
        nested = _find_first_key_value(feedback, {"share_count"}, max_depth=6)
        if isinstance(nested, dict) and isinstance(nested.get("count"), int):
            return nested["count"]
    return None


def _extract_actors_from_story(story: dict[str, Any]) -> tuple[str | None, str | None]:
    actor_lists = [
        story.get("actors"),
        _dig(story, "comet_sections", "actor_photo", "story", "actors"),
        _dig(story, "comet_sections", "context_layout", "story", "comet_sections", "actor_photo", "story", "actors"),
        _dig(story, "comet_sections", "content", "story", "actors"),
    ]
    for actors in actor_lists:
        if isinstance(actors, list) and actors and isinstance(actors[0], dict):
            name = actors[0].get("name")
            url = _normalize_fb_url(_first_non_empty(actors[0].get("url"), actors[0].get("profile_url")))
            if name:
                return str(name), url
    # Fallback to author dict if present
    author = story.get("author")
    if isinstance(author, dict) and author.get("name"):
        return str(author["name"]), _normalize_fb_url(author.get("url"))
    return None, None


def _extract_group_or_page(story: dict[str, Any], author_name: str | None) -> str | None:
    target_candidates = [
        _dig(story, "target_group", "name"),
        _dig(story, "group", "name"),
        _dig(story, "to", "name"),
        _dig(story, "comet_sections", "context_layout", "story", "to", "name"),
        _dig(story, "comet_sections", "context_layout", "story", "comet_sections", "title", "story", "to", "name"),
        _dig(story, "comet_sections", "title", "story", "to", "name"),
        _dig(story, "feedback", "associated_group", "name"),
    ]
    for candidate in target_candidates:
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()

    to_obj = _find_first_key_value(story.get("comet_sections"), {"to"}, max_depth=6)
    if isinstance(to_obj, dict) and isinstance(to_obj.get("name"), str) and to_obj["name"].strip():
        return to_obj["name"].strip()

    return author_name


def _extract_story_text(story: dict[str, Any]) -> str:
    text_candidates = [
        _dig(story, "message", "text"),
        _dig(story, "comet_sections", "content", "story", "message", "text"),
        _dig(story, "comet_sections", "content", "story", "comet_sections", "message", "story", "message", "text"),
        _dig(story, "comet_sections", "content", "story", "comet_sections", "message_container", "story", "message", "text"),
        _dig(story, "comet_sections", "message", "story", "message", "text"),
        _dig(story, "attached_story", "message", "text"),
        _dig(story, "comet_sections", "content", "story", "attached_story", "message", "text"),
    ]
    parts: list[str] = []
    for txt in text_candidates:
        if isinstance(txt, str) and txt.strip() and txt.strip() not in parts:
            parts.append(txt.strip())

    if not parts:
        msg_obj = _find_first_key_value(story.get("comet_sections"), {"message"}, max_depth=6)
        if isinstance(msg_obj, dict) and isinstance(msg_obj.get("text"), str) and msg_obj["text"].strip():
            parts.append(msg_obj["text"].strip())

    return "\n".join(parts)


def _extract_story_timestamp(story: dict[str, Any]) -> tuple[int | None, str | None]:
    ts_candidates = [
        story.get("creation_time"),
        story.get("publish_time"),
        story.get("timestamp"),
        _dig(story, "comet_sections", "timestamp", "story", "creation_time"),
        _dig(story, "comet_sections", "context_layout", "story", "creation_time"),
        _dig(story, "comet_sections", "content", "story", "creation_time"),
    ]
    for candidate in ts_candidates:
        ts, iso = _epoch_to_iso(candidate)
        if ts is not None:
            return ts, iso

    found = _find_first_key_value(story.get("comet_sections"), {"creation_time", "publish_time"}, max_depth=7)
    return _epoch_to_iso(found)


def _extract_story_url(story: dict[str, Any], post_id: str | None) -> str | None:
    url_candidates = [
        story.get("wwwURL"),
        story.get("permalink_url"),
        story.get("url"),
        _dig(story, "comet_sections", "timestamp", "story", "url"),
        _dig(story, "comet_sections", "context_layout", "story", "url"),
        _dig(story, "comet_sections", "feedback", "story", "url"),
        _dig(story, "feedback", "url"),
    ]
    for candidate in url_candidates:
        normalized = _normalize_fb_url(candidate)
        if normalized and "facebook.com" in normalized:
            return normalized

    found_url = _find_first_key_value(story.get("comet_sections"), {"wwwURL", "permalink_url", "url"}, max_depth=7)
    normalized = _normalize_fb_url(found_url)
    if normalized and "facebook.com" in normalized:
        return normalized
    if post_id and post_id.isdigit():
        return f"https://www.facebook.com/{post_id}"
    return None


def _extract_feedback_node(story: dict[str, Any]) -> dict[str, Any] | None:
    candidates = [
        story.get("feedback"),
        _dig(story, "comet_sections", "feedback", "story", "feedback_context", "feedback_target_with_context", "ufi_renderer", "feedback"),
        _dig(story, "comet_sections", "feedback", "story", "feedback_context", "feedback_target_with_context"),
        _dig(story, "comet_sections", "feedback", "story", "feedback"),
        _dig(story, "comet_sections", "content", "story", "feedback"),
    ]
    for cand in candidates:
        if isinstance(cand, dict):
            return cand
    found = _find_first_key_value(story.get("comet_sections"), {"feedback"}, max_depth=6)
    return found if isinstance(found, dict) else None


def _extract_post_from_story(story: dict[str, Any]) -> dict[str, Any] | None:
    content_story = _dig(story, "comet_sections", "content", "story")
    feedback = _extract_feedback_node(story)

    raw_post_id = _first_non_empty(
        story.get("post_id"),
        content_story.get("post_id") if isinstance(content_story, dict) else None,
        story.get("top_level_post_id"),
        feedback.get("subscription_target_id") if isinstance(feedback, dict) else None,
        _decode_fb_id(story.get("id")),
        _decode_fb_id(feedback.get("id")) if isinstance(feedback, dict) else None,
    )
    if not raw_post_id:
        return None
    post_id = str(raw_post_id).strip()

    text = _extract_story_text(story)
    ts, created_at = _extract_story_timestamp(story)
    author, author_url = _extract_actors_from_story(story)
    group_or_page = _extract_group_or_page(story, author)
    url = _extract_story_url(story, post_id)

    # Infer post source_type from story fields
    post_source_type = "page"
    if (
        _dig(story, "target_group", "name")
        or _dig(story, "group", "name")
        or _dig(story, "feedback", "associated_group", "name")
        or (url and "/groups/" in url)
    ):
        post_source_type = "group"
    else:
        actor_list = story.get("actors") or _dig(story, "comet_sections", "actor_photo", "story", "actors")
        if isinstance(actor_list, list) and actor_list and isinstance(actor_list[0], dict):
            actor_type = str(actor_list[0].get("__typename") or "")
            if actor_type == "User":
                post_source_type = "profile"
            elif actor_type == "Page":
                post_source_type = "page"

    reaction_count = _extract_count_from_feedback(feedback, "reaction")
    comment_count = _extract_count_from_feedback(feedback, "comment")
    share_count = _extract_count_from_feedback(feedback, "share")

    # Filter out bare skeleton nodes that carry neither text nor timestamp/url/author
    if not text and not author and not url:
        return None

    return {
        "post_id": post_id,
        "text": text,
        "timestamp": ts,
        "created_at": created_at,
        "author": author,
        "author_url": author_url,
        "group_or_page": group_or_page,
        "source_name": group_or_page,
        "source_type": post_source_type,
        "url": url,
        "reaction_count": reaction_count if reaction_count is not None else 0,
        "comment_count": comment_count if comment_count is not None else 0,
        "share_count": share_count if share_count is not None else 0,
    }


def _extract_comment_node(node: dict[str, Any], parent_post_id: str | None = None) -> dict[str, Any] | None:
    comment_id = _first_non_empty(node.get("legacy_fbid"), _decode_fb_id(node.get("id")))
    body_text = _first_non_empty(
        _dig(node, "body", "text"),
        _dig(node, "preferred_body", "text"),
        _dig(node, "message", "text"),
    )
    author_name = _dig(node, "author", "name")
    if not comment_id or (not body_text and not author_name):
        return None

    ts, created_at = _epoch_to_iso(
        _first_non_empty(node.get("created_time"), node.get("timestamp"))
    )
    feedback = node.get("feedback") if isinstance(node.get("feedback"), dict) else {}
    reactions = _first_non_empty(
        _dig(feedback, "reactors", "count"),
        _dig(feedback, "reaction_count", "count"),
        0,
    )

    return {
        "comment_id": str(comment_id),
        "post_id": parent_post_id or _decode_fb_id(_dig(node, "feedback", "associated_group", "id")),
        "author": str(author_name) if author_name else None,
        "author_url": _normalize_fb_url(_dig(node, "author", "url")),
        "text": str(body_text or "").strip(),
        "timestamp": ts,
        "created_at": created_at,
        "reaction_count": int(reactions) if isinstance(reactions, int) else 0,
    }


def _is_story_candidate(obj: dict[str, Any]) -> bool:
    typename = obj.get("__typename")
    if typename == "Story" and (
        "post_id" in obj or "comet_sections" in obj or "message" in obj or "feedback" in obj
    ):
        return True
    if "post_id" in obj and ("comet_sections" in obj or "message" in obj or "actors" in obj):
        return True
    return False


def _is_comment_candidate(obj: dict[str, Any]) -> bool:
    if obj.get("__typename") == "Comment":
        return True
    if "body" in obj and "author" in obj and ("created_time" in obj or "legacy_fbid" in obj):
        return True
    return False


def _detect_privacy_from_node(obj: dict[str, Any]) -> str | None:
    if obj.get("__typename") == "Group" or "privacy_info" in obj or "visibility" in obj:
        vis = str(obj.get("visibility") or "").upper()
        privacy_title = str(_dig(obj, "privacy_info", "title", "text") or "").lower()
        if "PRIVATE" in vis or "private" in privacy_title or "nhóm riêng tư" in privacy_title:
            return "private"
        if "PUBLIC" in vis or "public" in privacy_title or "nhóm công khai" in privacy_title:
            return "public"
    return None


def _detect_source_from_node(obj: dict[str, Any]) -> tuple[str | None, str | None]:
    typename = obj.get("__typename")
    name = obj.get("name")
    if typename == "Group" and isinstance(name, str) and name.strip():
        return "group", name.strip()
    if typename == "Page" and isinstance(name, str) and name.strip():
        return "page", name.strip()
    if typename == "User" and isinstance(name, str) and name.strip() and (
        "profile_header_renderer" in obj or "timeline_feed_units" in obj or "bio_text" in obj
    ):
        return "profile", name.strip()
    return None, None


def parse_graphql_payload(raw_text: str) -> ParsedGraphQLResult:
    """Extract posts, comments, errors, and group privacy signals from GraphQL response text."""
    result = ParsedGraphQLResult()
    chunks = parse_json_chunks(raw_text)
    seen_post_ids: set[str] = set()
    seen_comment_ids: set[str] = set()

    def walk(node: Any, active_post_id: str | None = None) -> None:
        if isinstance(node, dict):
            privacy = _detect_privacy_from_node(node)
            if privacy and result.group_privacy is None:
                result.group_privacy = privacy

            src_type, src_name = _detect_source_from_node(node)
            if src_type and result.detected_source_type is None:
                result.detected_source_type = src_type
            if src_name and result.detected_source_name is None:
                result.detected_source_name = src_name

            next_post_id = active_post_id
            if _is_story_candidate(node):
                post = _extract_post_from_story(node)
                if post:
                    next_post_id = post["post_id"]
                    if post["post_id"] not in seen_post_ids:
                        seen_post_ids.add(post["post_id"])
                        result.posts.append(post)

            if _is_comment_candidate(node):
                comment = _extract_comment_node(node, parent_post_id=next_post_id)
                if comment and comment["comment_id"] not in seen_comment_ids:
                    seen_comment_ids.add(comment["comment_id"])
                    result.comments.append(comment)

            for value in node.values():
                if isinstance(value, (dict, list)):
                    walk(value, active_post_id=next_post_id)
        elif isinstance(node, list):
            for item in node:
                if isinstance(item, (dict, list)):
                    walk(item, active_post_id=active_post_id)

    for chunk in chunks:
        if isinstance(chunk.get("errors"), list):
            for err in chunk["errors"]:
                if isinstance(err, dict):
                    result.errors.append(err)
        if isinstance(chunk.get("error"), int) or isinstance(chunk.get("errorSummary"), str):
            result.errors.append(
                {
                    "code": chunk.get("error"),
                    "summary": chunk.get("errorSummary"),
                    "description": chunk.get("errorDescription"),
                }
            )
        walk(chunk)

    return result
