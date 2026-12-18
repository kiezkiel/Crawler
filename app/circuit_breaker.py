"""Safety Circuit Breaker: detects Facebook checkpoints/locks, takes screenshots, and locks UI."""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Awaitable, Callable

from app import config

if TYPE_CHECKING:
    from playwright.async_api import Page
    from app.db import Database


URL_TRIP_PATTERNS: tuple[str, ...] = (
    "/checkpoint/",
    "/checkpoint?",
    "checkpoint_required",
    "/login/",
    "/login.php",
    "/recover/",
    "/two_step_verification",
    "/account/status",
    "/disabled",
)

PAGE_WARNING_MARKERS: tuple[str, ...] = (
    "your account has been locked",
    "we suspended your account",
    "confirm your identity",
    "help us confirm it's you",
    "you're temporarily blocked",
    "we noticed unusual activity",
    "tài khoản của bạn đã bị khóa",
    "chúng tôi đã đình chỉ tài khoản",
    "xác nhận danh tính",
    "bạn tạm thời bị chặn",
    "hoạt động bất thường",
)

GRAPHQL_WARNING_MARKERS: tuple[str, ...] = (
    "checkpoint_required",
    "your account has been locked",
    "we suspended your account",
    "you're temporarily blocked",
    "tài khoản của bạn đã bị khóa",
    "bạn tạm thời bị chặn",
)

GRAPHQL_LOCK_ERROR_CODES: set[int] = {
    1357001,  # Not logged in / session invalidated
    1357004,  # Session expired / invalid
    1404006,  # Checkpoint / security action required
    1404078,  # Security challenge
    368,      # Temporarily blocked
}


class CircuitBreaker:
    """Monitors browser navigations and GraphQL responses for account safety triggers."""

    def __init__(
        self,
        db: Database,
        log_fn: Callable[[str, str], Awaitable[None]] | None = None,
        broadcast_fn: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> None:
        self.db = db
        self._log_fn = log_fn
        self._broadcast_fn = broadcast_fn
        self._trip_lock = asyncio.Lock()
        self.tripped: bool = False
        self.state: dict[str, Any] = {
            "tripped": False,
            "reason": None,
            "screenshot": None,
            "tripped_at": None,
        }

    async def sync_from_db(self) -> dict[str, Any]:
        self.state = await self.db.get_circuit_breaker_state()
        self.tripped = bool(self.state.get("tripped", False))
        return self.state

    @staticmethod
    def check_url(url: str | None) -> str | None:
        if not url:
            return None
        lowered = url.lower()
        for pattern in URL_TRIP_PATTERNS:
            if pattern in lowered:
                return f"Safety redirect detected in URL ({pattern}): {url}"
        return None

    @staticmethod
    def check_graphql_errors(errors: list[dict[str, Any]]) -> str | None:
        for err in errors:
            code = err.get("code")
            if isinstance(code, int) and code in GRAPHQL_LOCK_ERROR_CODES:
                summary = err.get("summary") or err.get("message") or f"GraphQL error {code}"
                return f"Facebook safety error code {code}: {summary}"
            combined = " ".join(
                str(err.get(k) or "") for k in ("message", "summary", "description")
            ).lower()
            for marker in GRAPHQL_WARNING_MARKERS:
                if marker in combined:
                    return f"Facebook warning in GraphQL response: {marker}"
        return None

    @staticmethod
    def check_raw_text_warning(text: str | None) -> str | None:
        if not text:
            return None
        lowered = text.lower()
        for marker in GRAPHQL_WARNING_MARKERS:
            if marker in lowered:
                return f"Safety warning marker detected: {marker}"
        return None

    async def inspect_page(self, page: Page) -> str | None:
        """Inspect current page URL and body markers (when not in interactive login)."""
        url_reason = self.check_url(page.url)
        if url_reason:
            return url_reason

        try:
            snapshot = await asyncio.wait_for(
                page.evaluate(
                    """() => {
                        const title = (document.title || '').toLowerCase();
                        const hasFeed = Boolean(document.querySelector('[role="feed"], [role="main"] [role="article"]'));
                        const text = (document.body ? document.body.innerText : '').slice(0, 3000).toLowerCase();
                        return { title, hasFeed, text };
                    }"""
                ),
                timeout=4.0,
            )
        except Exception:
            return None

        title = str(snapshot.get("title") or "")
        body_text = str(snapshot.get("text") or "")
        has_feed = bool(snapshot.get("hasFeed"))

        if ("log in" in title or "đăng nhập" in title) and not has_feed:
            return f"Redirected to Facebook login screen (title: {title})"

        for marker in PAGE_WARNING_MARKERS:
            if marker in title or (not has_feed and marker in body_text):
                return f"Account warning detected on page: '{marker}'"

        return None

    async def trip(self, reason: str, page: Page | None = None) -> dict[str, Any]:
        """Trip the circuit breaker, capture screenshot to logs/, persist, and broadcast."""
        async with self._trip_lock:
            self.tripped = True
            screenshot_name: str | None = None

            if page is not None:
                try:
                    if not page.is_closed():
                        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
                        screenshot_name = f"checkpoint_{ts}.png"
                        screenshot_path: Path = config.LOGS_DIR / screenshot_name
                        config.LOGS_DIR.mkdir(parents=True, exist_ok=True)
                        await asyncio.wait_for(
                            page.screenshot(path=str(screenshot_path), full_page=False),
                            timeout=6.0,
                        )
                except Exception as exc:
                    if self._log_fn:
                        await self._log_fn("WARN", f"Could not save checkpoint screenshot: {exc}")
                    screenshot_name = None

            self.state = await self.db.trip_circuit_breaker(reason, screenshot_name)

            if self._log_fn:
                msg = f"CIRCUIT BREAKER TRIPPED: {reason}"
                if screenshot_name:
                    msg += f" (screenshot saved: logs/{screenshot_name})"
                await self._log_fn("ERROR", msg)

            if self._broadcast_fn:
                await self._broadcast_fn(
                    {
                        "type": "circuit_breaker",
                        "data": self.state,
                    }
                )
            return self.state

    async def clear(self) -> dict[str, Any]:
        async with self._trip_lock:
            self.tripped = False
            self.state = await self.db.clear_circuit_breaker()
            if self._log_fn:
                await self._log_fn("WARN", "Safety circuit breaker manually cleared by operator.")
            if self._broadcast_fn:
                await self._broadcast_fn(
                    {
                        "type": "circuit_breaker",
                        "data": self.state,
                    }
                )
            return self.state
