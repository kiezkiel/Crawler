"""Single-worker sequential Camoufox browser controller for Auth Gate and Dual-Flow crawling."""

from __future__ import annotations

import asyncio
import random
import shutil
import time
import uuid
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, AsyncIterator, Awaitable, Callable
from urllib.parse import quote_plus, urlparse

from camoufox.async_api import AsyncCamoufox

from app import config
from app.worker import RawGraphQLJob, RunSession

if TYPE_CHECKING:
    from playwright.async_api import BrowserContext, Page, Response, Route

    from app.circuit_breaker import CircuitBreaker
    from app.db import Database
    from app.worker import WorkerPipeline


BLOCKED_RESOURCE_TYPES: set[str] = {"image", "imageset", "media", "font"}
BLOCKED_EXTENSIONS: tuple[str, ...] = (
    ".mp4",
    ".webm",
    ".m4s",
    ".mov",
    ".avi",
    ".mkv",
    ".woff",
    ".woff2",
    ".ttf",
    ".otf",
    ".eot",
)

PRIVATE_GROUP_MARKERS: tuple[str, ...] = (
    "private group",
    "nhóm riêng tư",
    "only members can see who's in the group",
    "chỉ thành viên mới có thể nhìn thấy mọi người trong nhóm",
    "this content isn't available right now",
    "nội dung này hiện không hiển thị",
    "you must join this group",
    "bạn phải tham gia nhóm này",
)


def _human_delay(min_s: float, max_s: float) -> float:
    return random.uniform(min_s, max_s)


class BrowserManager:
    """Enforces 1 sequential Camoufox browser/tab for Facebook I/O + Auth Gate."""

    def __init__(
        self,
        db: Database,
        worker: WorkerPipeline,
        circuit_breaker: CircuitBreaker,
        log_fn: Callable[[str, str], Awaitable[None]],
        broadcast_fn: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        self.db = db
        self.worker = worker
        self.circuit_breaker = circuit_breaker
        self._log = log_fn
        self._broadcast = broadcast_fn

        self._browser_lock = asyncio.Lock()
        self._active_task: asyncio.Task[Any] | None = None
        self._stop_requested: bool = False
        self._stop_reason: str | None = None

        self.auth_status: str = "unauthenticated"  # unauthenticated | verifying | signing_in | authenticated
        self.user_id: str | None = None
        self.last_auth_error: str | None = None
        self.current_run: dict[str, Any] | None = None

    def get_auth_state(self) -> dict[str, Any]:
        return {
            "status": self.auth_status,
            "authenticated": self.auth_status == "authenticated",
            "user_id": self.user_id,
            "error": self.last_auth_error,
            "profile_exists": self.has_profile_cookies(),
        }

    @staticmethod
    def has_profile_cookies() -> bool:
        cookies_db = config.SESSION_PROFILE_DIR / "cookies.sqlite"
        return cookies_db.exists() and cookies_db.stat().st_size > 0

    def is_busy(self) -> bool:
        return self._browser_lock.locked() or (
            self._active_task is not None and not self._active_task.done()
        )

    async def _emit_auth_state(self) -> None:
        await self._broadcast({"type": "auth_state", "data": self.get_auth_state()})

    async def _emit_progress(
        self,
        run_id: str,
        phase: str,
        current: int,
        total: int,
        label: str,
        status: str = "running",
    ) -> None:
        pct = int((current / total) * 100) if total > 0 else 0
        self.current_run = {
            "run_id": run_id,
            "phase": phase,
            "current": current,
            "total": total,
            "percent": min(100, max(0, pct)),
            "label": label,
            "status": status,
        }
        await self._broadcast({"type": "progress", "data": self.current_run})

    @asynccontextmanager
    async def _open_camoufox(
        self, *, headless: bool, low_resource: bool
    ) -> AsyncIterator[BrowserContext]:
        config.ensure_directories()
        kwargs: dict[str, Any] = {
            "persistent_context": True,
            "user_data_dir": str(config.SESSION_PROFILE_DIR),
            "headless": headless,
            "geoip": True,
        }
        if low_resource:
            kwargs["block_images"] = True
            kwargs["block_webgl"] = True

        try:
            async with AsyncCamoufox(**kwargs) as context:
                yield context
        except Exception as exc:
            # Graceful fallback if GeoIP lookup fails offline or without proxy
            if "geoip" in str(exc).lower():
                await self._log(
                    "WARN",
                    f"GeoIP initialization fallback triggered ({exc}); retrying without geoip auto-lookup.",
                )
                kwargs.pop("geoip", None)
                async with AsyncCamoufox(**kwargs) as context:
                    yield context
            else:
                raise

    async def _prepare_single_page(
        self, context: BrowserContext, *, low_resource: bool
    ) -> Page:
        pages = list(context.pages)
        page = pages[0] if pages else await context.new_page()
        for extra in pages[1:]:
            try:
                await extra.close()
            except Exception:
                pass

        # Never allow multiple Facebook tabs simultaneously
        def _close_popup(new_page: Page) -> None:
            if new_page is not page:
                asyncio.create_task(self._safe_close_page(new_page))

        context.on("page", _close_popup)

        if low_resource:
            async def _route_handler(route: Route) -> None:
                req = route.request
                if req.resource_type in BLOCKED_RESOURCE_TYPES:
                    await route.abort()
                    return
                path = urlparse(req.url).path.lower()
                if path.endswith(BLOCKED_EXTENSIONS):
                    await route.abort()
                    return
                await route.continue_()

            await page.route("**/*", _route_handler)

        page.set_default_navigation_timeout(config.PAGE_GOTO_TIMEOUT_MS)
        return page

    @staticmethod
    async def _safe_close_page(page: Page) -> None:
        try:
            if not page.is_closed():
                await page.close()
        except Exception:
            pass

    @staticmethod
    async def _extract_fb_auth_cookies(context: BrowserContext) -> tuple[bool, str | None]:
        cookies = await context.cookies(["https://www.facebook.com", "https://facebook.com"])
        by_name = {c.get("name"): c.get("value") for c in cookies if c.get("name")}
        c_user = by_name.get("c_user")
        xs = by_name.get("xs")
        if c_user and xs:
            return True, str(c_user)
        return False, None

    @staticmethod
    def _is_auth_or_checkpoint_url(url: str) -> bool:
        lowered = (url or "").lower()
        return any(
            token in lowered
            for token in ("/login", "login.php", "/checkpoint", "/two_step_verification", "/recover")
        )

    async def startup_auth_check(self) -> dict[str, Any]:
        """Verify existing session_profile on startup without crashing if Camoufox binary isn't fetched."""
        if not self.has_profile_cookies():
            self.auth_status = "unauthenticated"
            self.user_id = None
            await self._emit_auth_state()
            return self.get_auth_state()
        return await self.verify_session()

    async def verify_session(self) -> dict[str, Any]:
        """Verify saved session_profile in headless Camoufox."""
        if self.is_busy():
            return self.get_auth_state()

        async with self._browser_lock:
            self.auth_status = "verifying"
            self.last_auth_error = None
            await self._emit_auth_state()
            await self._log("INFO", "Verifying Facebook session in D:\\milo-crawler\\session_profile...")

            try:
                async with self._open_camoufox(headless=True, low_resource=True) as context:
                    page = await self._prepare_single_page(context, low_resource=True)
                    await page.goto("https://www.facebook.com/", wait_until="domcontentloaded")
                    await asyncio.sleep(2.0)

                    has_cookies, uid = await self._extract_fb_auth_cookies(context)
                    on_auth_gate = self._is_auth_or_checkpoint_url(page.url)

                    if "/checkpoint" in page.url.lower():
                        await self.circuit_breaker.trip(
                            f"Checkpoint encountered during session verification: {page.url}",
                            page=page,
                        )
                        self.auth_status = "unauthenticated"
                        self.user_id = None
                        self.last_auth_error = "Account checkpoint detected during verification."
                    elif has_cookies and not on_auth_gate:
                        self.auth_status = "authenticated"
                        self.user_id = uid
                        await self._log("SUCCESS", f"Facebook session verified (c_user={uid}).")
                    else:
                        self.auth_status = "unauthenticated"
                        self.user_id = None
                        self.last_auth_error = "No active Facebook login cookies found."
                        await self._log("WARN", "Facebook session is not authenticated.")
            except Exception as exc:
                self.auth_status = "unauthenticated"
                self.user_id = None
                self.last_auth_error = str(exc)
                await self._log("ERROR", f"Session verification failed: {exc}")

            await self._emit_auth_state()
            return self.get_auth_state()

    async def start_interactive_login(self) -> dict[str, Any]:
        """Launch headed Camoufox window for manual Facebook sign-in and poll until authenticated."""
        if self.is_busy():
            raise RuntimeError("Browser is currently busy with another operation.")

        self._stop_requested = False
        self._active_task = asyncio.create_task(self._login_flow_task(), name="fb-login")
        return {"started": True}

    async def _login_flow_task(self) -> None:
        async with self._browser_lock:
            self.auth_status = "signing_in"
            self.last_auth_error = None
            await self._emit_auth_state()
            await self._log(
                "INFO",
                "Opening headed Camoufox browser for Facebook login. Complete sign-in in the browser window...",
            )

            try:
                async with self._open_camoufox(headless=False, low_resource=False) as context:
                    page = await self._prepare_single_page(context, low_resource=False)
                    await page.goto("https://www.facebook.com/", wait_until="domcontentloaded")

                    deadline = time.monotonic() + config.LOGIN_TIMEOUT_SECONDS
                    authenticated = False
                    uid: str | None = None

                    while time.monotonic() < deadline and not self._stop_requested:
                        if page.is_closed():
                            await self._log("WARN", "Login window closed by user before completion.")
                            break

                        has_cookies, found_uid = await self._extract_fb_auth_cookies(context)
                        current_url = page.url or ""
                        if has_cookies and not self._is_auth_or_checkpoint_url(current_url):
                            # Confirm feed/home settled
                            await asyncio.sleep(2.0)
                            has_cookies2, found_uid2 = await self._extract_fb_auth_cookies(context)
                            if has_cookies2 and not self._is_auth_or_checkpoint_url(page.url):
                                authenticated = True
                                uid = found_uid2 or found_uid
                                break

                        await asyncio.sleep(config.LOGIN_POLL_INTERVAL_SECONDS)

                    if authenticated:
                        # Allow Firefox/Camoufox to flush cookies.sqlite cleanly
                        await asyncio.sleep(1.5)
                        self.auth_status = "authenticated"
                        self.user_id = uid
                        await self._log(
                            "SUCCESS",
                            f"Facebook sign-in detected (c_user={uid}). Session persisted to D:\\milo-crawler\\session_profile.",
                        )
                    else:
                        self.auth_status = "unauthenticated"
                        self.user_id = None
                        if not self.last_auth_error:
                            self.last_auth_error = "Sign-in did not complete or timed out."
                        await self._log("WARN", "Facebook sign-in was not completed.")
            except Exception as exc:
                self.auth_status = "unauthenticated"
                self.user_id = None
                self.last_auth_error = str(exc)
                await self._log("ERROR", f"Interactive login error: {exc}")

            await self._emit_auth_state()

    async def logout_clear_session(self) -> dict[str, Any]:
        """Clear D:\\milo-crawler\\session_profile and reset auth state."""
        if self.is_busy():
            raise RuntimeError("Stop any active crawl or login window before clearing session.")

        async with self._browser_lock:
            for item in config.SESSION_PROFILE_DIR.iterdir():
                if item.is_dir():
                    shutil.rmtree(item, ignore_errors=True)
                else:
                    try:
                        item.unlink()
                    except OSError:
                        pass
            self.auth_status = "unauthenticated"
            self.user_id = None
            self.last_auth_error = None
            await self._log("WARN", "Cleared Facebook session profile in D:\\milo-crawler\\session_profile.")
            await self._emit_auth_state()
            return self.get_auth_state()

    async def emergency_stop(self) -> dict[str, Any]:
        """Immediately signal any running crawl/login to abort."""
        self._stop_requested = True
        self._stop_reason = "emergency_stop"
        await self._log("WARN", "EMERGENCY STOP triggered by operator. Aborting active browser run...")
        return {"stop_requested": True}

    def _can_continue(self) -> bool:
        return not self._stop_requested and not self.circuit_breaker.tripped

    async def _attach_graphql_interceptor(
        self,
        page: Page,
        session: RunSession,
        target_ctx_getter: Callable[[], dict[str, Any]],
    ) -> None:
        async def _handle_response(response: Response) -> None:
            try:
                resp_url = response.url
                url_trip = self.circuit_breaker.check_url(resp_url)
                if url_trip:
                    await self.circuit_breaker.trip(url_trip, page=page)
                    self._stop_requested = True
                    self._stop_reason = "circuit_breaker"
                    return

                if "/api/graphql" not in resp_url:
                    return
                if response.status >= 400 and response.status not in (401, 403, 429):
                    return

                raw_text = await response.text()
                if not raw_text:
                    return

                # Hard Rate Limiter: increment SQLite counter on every GraphQL hit
                rate = await self.db.increment_graphql_request()
                session.graphql_requests += 1
                await self._broadcast({"type": "usage_update", "data": rate})

                warning_reason = self.circuit_breaker.check_raw_text_warning(raw_text)
                if warning_reason:
                    await self.circuit_breaker.trip(warning_reason, page=page)
                    self._stop_requested = True
                    self._stop_reason = "circuit_breaker"
                    return

                ctx = target_ctx_getter()
                self.worker.enqueue(
                    RawGraphQLJob(
                        run_id=session.run_id,
                        source_type=ctx["source_type"],
                        source_value=ctx["source_value"],
                        source_label=ctx["source_label"],
                        target_url=ctx["target_url"],
                        raw_text=raw_text,
                        dedupe_against_history=ctx.get("dedupe_against_history", True),
                    )
                )

                if rate["cap_reached"]:
                    self._stop_requested = True
                    self._stop_reason = "rate_limit"
                    await self._log(
                        "ERROR",
                        f"HARD RATE LIMIT REACHED ({rate['graphql_requests']}/{rate['daily_cap']}). Stopping immediately.",
                    )
            except Exception as exc:
                # Response body may be unavailable if page navigated away mid-flight
                if "No resource with given identifier" not in str(exc) and "Target" not in str(exc):
                    await self._log("WARN", f"GraphQL response hook warning: {exc}")

        def _on_response(response: Response) -> None:
            asyncio.create_task(_handle_response(response))

        def _on_frame_nav(frame: Any) -> None:
            if frame == page.main_frame:
                reason = self.circuit_breaker.check_url(frame.url)
                if reason:
                    self._stop_requested = True
                    self._stop_reason = "circuit_breaker"
                    asyncio.create_task(self.circuit_breaker.trip(reason, page=page))

        page.on("response", _on_response)
        page.on("framenavigated", _on_frame_nav)

    async def _check_page_safety(self, page: Page) -> bool:
        reason = await self.circuit_breaker.inspect_page(page)
        if reason:
            await self.circuit_breaker.trip(reason, page=page)
            self._stop_requested = True
            self._stop_reason = "circuit_breaker"
            return False
        return True

    async def _human_scroll(self, page: Page) -> None:
        delta = random.randint(620, 1180)
        await page.evaluate(f"window.scrollBy({{ top: {delta}, behavior: 'smooth' }});")
        await asyncio.sleep(_human_delay(config.SCROLL_DELAY_MIN, config.SCROLL_DELAY_MAX))

    async def _detect_private_group_on_page(
        self, page: Page, session: RunSession, target_url: str
    ) -> tuple[bool, str | None, str | None]:
        if target_url in session.detected_private_urls:
            meta = session.detected_sources.get(target_url, {})
            return True, meta.get("source_name"), "GraphQL Group visibility marked Private"

        try:
            probe = await asyncio.wait_for(
                page.evaluate(
                    """() => {
                        const title = document.title || '';
                        const h1 = document.querySelector('h1');
                        const heading = h1 ? h1.innerText.trim() : '';
                        const body = (document.body ? document.body.innerText : '').slice(0, 3500).toLowerCase();
                        const feedCount = document.querySelectorAll('[role="feed"] [role="article"]').length;
                        return { title, heading, body, feedCount };
                    }"""
                ),
                timeout=4.0,
            )
        except Exception:
            return False, None, None

        body = str(probe.get("body") or "")
        heading = str(probe.get("heading") or "") or None
        feed_count = int(probe.get("feedCount") or 0)

        for marker in PRIVATE_GROUP_MARKERS:
            if marker in body:
                if marker in ("private group", "nhóm riêng tư") or feed_count == 0:
                    return True, heading, f"Private/restricted group detected ('{marker}')"
        return False, heading, None

    async def _collect_comments_for_posts(
        self,
        page: Page,
        post_urls: list[str],
        active_ctx: dict[str, Any],
        max_posts: int,
    ) -> None:
        visited = 0
        for post_url in post_urls:
            if visited >= max_posts or not self._can_continue():
                break
            visited += 1
            active_ctx["target_url"] = post_url
            await self._log("INFO", f"Collecting comments ({visited}/{min(len(post_urls), max_posts)}): {post_url}")
            try:
                await page.goto(post_url, wait_until="domcontentloaded")
                await asyncio.sleep(_human_delay(config.COMMENT_EXPAND_DELAY_MIN, config.COMMENT_EXPAND_DELAY_MAX))
                if not await self._check_page_safety(page):
                    break
                await self._human_scroll(page)
            except Exception as exc:
                await self._log("WARN", f"Skipped comment fetch on {post_url}: {exc}")

    # ------------------------------------------------------------------
    # Flow 1: Discovery Daily Keyword Crawler
    # ------------------------------------------------------------------
    async def start_keyword_batch(self, *, collect_comments: bool = False) -> dict[str, Any]:
        await self._pre_run_guards()
        rotation = await self.db.get_rotation_preview()
        keywords: list[str] = rotation["todays_keywords"]
        run_id = f"kw_{uuid.uuid4().hex[:10]}"

        self._stop_requested = False
        self._stop_reason = None
        self._active_task = asyncio.create_task(
            self._run_keyword_batch_task(run_id, keywords, collect_comments),
            name=f"crawl-{run_id}",
        )
        return {"run_id": run_id, "keywords": keywords, "collect_comments": collect_comments}

    async def _run_keyword_batch_task(
        self, run_id: str, keywords: list[str], collect_comments: bool
    ) -> None:
        session = RunSession(run_id=run_id, run_type="discovery_keywords")
        self.worker.register_run(session)
        await self.db.create_run(
            run_id=run_id,
            run_type="keyword_batch",
            keywords=keywords,
            collect_comments=collect_comments,
        )
        await self.db.record_keyword_run_timestamp()

        active_ctx: dict[str, Any] = {
            "source_type": "keyword",
            "source_value": keywords[0] if keywords else config.ANCHOR_KEYWORD,
            "source_label": keywords[0] if keywords else config.ANCHOR_KEYWORD,
            "target_url": "",
            "dedupe_against_history": True,
        }

        final_status = "completed"
        error_msg: str | None = None
        zip_filename: str | None = None

        async with self._browser_lock:
            await self._log(
                "INFO",
                f"Starting Discovery Keyword Batch ({len(keywords)} keywords, comments={'ON' if collect_comments else 'OFF'}): {', '.join(keywords)}",
            )
            try:
                async with self._open_camoufox(headless=True, low_resource=True) as context:
                    page = await self._prepare_single_page(context, low_resource=True)
                    await self._attach_graphql_interceptor(page, session, lambda: active_ctx)

                    total = len(keywords)
                    for idx, kw in enumerate(keywords):
                        if not self._can_continue():
                            break
                        search_url = f"https://www.facebook.com/search/posts/?q={quote_plus(kw)}"
                        active_ctx.update(
                            {
                                "source_type": "keyword",
                                "source_value": kw,
                                "source_label": kw,
                                "target_url": search_url,
                                "dedupe_against_history": True,
                            }
                        )
                        await self._emit_progress(
                            run_id, "Discovery Keywords", idx + 1, total, f"Keyword: {kw}"
                        )
                        await self._log("INFO", f"[{idx + 1}/{total}] Searching keyword '{kw}'...")

                        await page.goto(search_url, wait_until="domcontentloaded")
                        await asyncio.sleep(_human_delay(2.5, 4.2))
                        if not await self._check_page_safety(page):
                            break

                        for scroll_num in range(1, config.KEYWORD_MAX_SCROLLS + 1):
                            if not self._can_continue():
                                break
                            await self._human_scroll(page)

                        # Advance SQLite cursor for each rotating keyword completed (skip index 0 = anchor 'milo')
                        if idx > 0 and self._can_continue():
                            await self.db.advance_rotation(steps=1, update_last_run_at=True)

                        if idx < total - 1 and self._can_continue():
                            await asyncio.sleep(
                                _human_delay(config.NAVIGATION_DELAY_MIN, config.NAVIGATION_DELAY_MAX)
                            )

                    if collect_comments and self._can_continue():
                        candidate_urls = [
                            p["url"]
                            for p in session.posts_by_id.values()
                            if p.get("url") and int(p.get("comment_count") or 0) > 0
                        ][: config.KEYWORD_MAX_COMMENT_POSTS]
                        if candidate_urls:
                            await self._collect_comments_for_posts(
                                page,
                                candidate_urls,
                                active_ctx,
                                config.KEYWORD_MAX_COMMENT_POSTS,
                            )

            except Exception as exc:
                final_status = "error"
                error_msg = str(exc)
                await self._log("ERROR", f"Keyword crawl error: {exc}")

            await self.worker.drain()

            if self.circuit_breaker.tripped:
                final_status = "circuit_breaker"
                error_msg = self.circuit_breaker.state.get("reason")
            elif self._stop_reason == "rate_limit":
                final_status = "rate_limited"
                error_msg = "Daily GraphQL cap reached."
            elif self._stop_requested:
                final_status = "stopped"
                error_msg = "Stopped by operator."

            if session.posts_by_id or session.comments_by_id:
                zip_filename = await self.worker.export_run_zip(session)
                await self._log("SUCCESS", f"Exported archive: ket-qua/{zip_filename}")
            else:
                await self._log("WARN", "No new unique posts collected in this batch; skipping empty ZIP.")

            await self.db.finish_run(
                run_id=run_id,
                status=final_status,
                posts_saved=len(session.posts_by_id),
                comments_saved=len(session.comments_by_id),
                graphql_requests=session.graphql_requests,
                zip_filename=zip_filename,
                error_message=error_msg,
            )
            await self._emit_progress(
                run_id,
                "Discovery Keywords",
                len(keywords),
                len(keywords),
                f"Finished ({final_status})",
                status=final_status,
            )
            self.current_run = None
            await self._broadcast({"type": "run_finished", "data": {"run_id": run_id, "status": final_status, "zip_filename": zip_filename}})

    # ------------------------------------------------------------------
    # Flow 2: Target URL Crawler (Discovery Test-Crawl & Focus Daily Crawl)
    # ------------------------------------------------------------------
    async def start_target_crawl(
        self,
        *,
        targets: list[dict[str, Any]],
        mode: str,  # "discovery_test" | "focus_daily"
        collect_comments: bool = True,
    ) -> dict[str, Any]:
        await self._pre_run_guards()
        if not targets:
            raise ValueError("At least one valid Facebook target URL is required.")

        run_id = f"tgt_{uuid.uuid4().hex[:10]}"
        self._stop_requested = False
        self._stop_reason = None
        self._active_task = asyncio.create_task(
            self._run_target_crawl_task(run_id, targets, mode, collect_comments),
            name=f"crawl-{run_id}",
        )
        return {"run_id": run_id, "targets": targets, "mode": mode}

    async def _run_target_crawl_task(
        self,
        run_id: str,
        targets: list[dict[str, Any]],
        mode: str,
        collect_comments: bool,
    ) -> None:
        is_discovery_test = mode == "discovery_test"
        run_type = "discovery_target_test" if is_discovery_test else "focus_daily"
        session = RunSession(run_id=run_id, run_type=run_type)
        self.worker.register_run(session)
        await self.db.create_run(
            run_id=run_id,
            run_type=run_type,
            target_url=", ".join(t["url"] for t in targets),
            collect_comments=collect_comments,
        )

        active_ctx: dict[str, Any] = {
            "source_type": targets[0]["source_type"],
            "source_value": targets[0]["url"],
            "source_label": targets[0].get("label") or targets[0]["identifier"],
            "target_url": targets[0]["url"],
            "dedupe_against_history": False,
        }

        final_status = "completed"
        error_msg: str | None = None
        zip_filename: str | None = None
        cutoff_ts = int(time.time()) - (config.GROUP_LOOKBACK_DAYS * 86400)

        async with self._browser_lock:
            await self._log(
                "INFO",
                f"Starting {'Discovery Test-Crawl (7d + up to 5 comments)' if is_discovery_test else 'Focus Daily Crawl'} on {len(targets)} target(s)...",
            )
            try:
                async with self._open_camoufox(headless=True, low_resource=True) as context:
                    page = await self._prepare_single_page(context, low_resource=True)
                    await self._attach_graphql_interceptor(page, session, lambda: active_ctx)

                    total = len(targets)
                    max_scrolls = (
                        config.TARGET_MAX_SCROLLS if is_discovery_test else config.FOCUS_MAX_SCROLLS
                    )

                    for idx, target in enumerate(targets):
                        if not self._can_continue():
                            break

                        base_url = target["url"]
                        src_type = target["source_type"]
                        label = target.get("label") or target.get("identifier") or base_url

                        nav_url = (
                            f"{base_url}?sorting_setting=CHRONOLOGICAL"
                            if src_type == "group" and "?" not in base_url
                            else base_url
                        )

                        active_ctx.update(
                            {
                                "source_type": src_type,
                                "source_value": base_url,
                                "source_label": label,
                                "target_url": base_url,
                                "dedupe_against_history": False,
                            }
                        )

                        await self._emit_progress(
                            run_id,
                            "Discovery Test-Crawl" if is_discovery_test else "Focus Daily Crawl",
                            idx + 1,
                            total,
                            f"{src_type.upper()}: {label}",
                        )
                        await self._log(
                            "INFO", f"[{idx + 1}/{total}] Navigating to {src_type} target: {nav_url}"
                        )

                        await page.goto(nav_url, wait_until="domcontentloaded")
                        await asyncio.sleep(_human_delay(2.8, 4.5))
                        if not await self._check_page_safety(page):
                            break

                        # Private group guard (primarily for groups, also checks unavailable content)
                        if src_type == "group":
                            is_priv, detected_name, priv_reason = await self._detect_private_group_on_page(
                                page, session, base_url
                            )
                            if is_priv:
                                await self.db.upsert_private_candidate(
                                    base_url, detected_name, priv_reason or "Private group"
                                )
                                await self._log(
                                    "WARN",
                                    f"Rejected private group '{detected_name or base_url}' -> logged to private_candidates.",
                                )
                                await self._broadcast(
                                    {
                                        "type": "private_candidate",
                                        "data": {"url": base_url, "name": detected_name, "reason": priv_reason},
                                    }
                                )
                                continue

                        # Scroll target feed sequentially
                        for _ in range(max_scrolls):
                            if not self._can_continue():
                                break
                            await self._human_scroll(page)

                            if is_discovery_test:
                                # Check if posts from this target already went beyond 7-day lookback
                                target_posts = [
                                    p
                                    for p in session.posts_by_id.values()
                                    if p.get("target_url") == base_url and p.get("timestamp")
                                ]
                                if len(target_posts) >= 4:
                                    recent_timestamps = sorted(
                                        (int(p["timestamp"]) for p in target_posts), reverse=True
                                    )
                                    older_tail = [ts for ts in recent_timestamps[-3:] if ts < cutoff_ts]
                                    if len(older_tail) == 3:
                                        await self._log(
                                            "INFO",
                                            f"[{label}] Reached 7-day lookback window; stopping scroll early.",
                                        )
                                        break

                        await self.worker.drain(timeout=8.0)

                        # Re-check GraphQL privacy detection after scrolling
                        if src_type == "group" and base_url in session.detected_private_urls:
                            meta = session.detected_sources.get(base_url, {})
                            await self.db.upsert_private_candidate(
                                base_url,
                                meta.get("source_name"),
                                "GraphQL Group visibility marked Private",
                            )
                            await self._log(
                                "WARN",
                                f"Group {base_url} confirmed private via GraphQL -> logged to private_candidates.",
                            )
                            continue

                        # Collect comments on up to 5 posts per target
                        target_posts_for_comments = [
                            p
                            for p in session.posts_by_id.values()
                            if p.get("target_url") == base_url
                            and p.get("url")
                            and (not is_discovery_test or not p.get("timestamp") or int(p["timestamp"]) >= cutoff_ts)
                        ]
                        target_posts_for_comments.sort(
                            key=lambda p: (int(p.get("comment_count") or 0), int(p.get("timestamp") or 0)),
                            reverse=True,
                        )
                        max_comments = (
                            config.TARGET_MAX_COMMENT_POSTS
                            if is_discovery_test
                            else (config.FOCUS_MAX_COMMENT_POSTS if collect_comments else 0)
                        )
                        if max_comments > 0 and target_posts_for_comments and self._can_continue():
                            comment_urls = [p["url"] for p in target_posts_for_comments[:max_comments]]
                            await self._collect_comments_for_posts(
                                page, comment_urls, active_ctx, max_comments
                            )

                        # Record candidate in 4-criteria scorer & update Focus crawl timestamp
                        meta = session.detected_sources.get(base_url, {})
                        refined_type = meta.get("source_type") or src_type
                        refined_name = meta.get("source_name") or label
                        posts_for_target = sum(
                            1 for p in session.posts_by_id.values() if p.get("target_url") == base_url
                        )
                        await self.db.upsert_group_candidate(
                            url=base_url,
                            source_name=refined_name,
                            source_type=refined_type,
                            posts_found=posts_for_target,
                        )
                        if not is_discovery_test:
                            await self.db.mark_focus_source_crawled(base_url)

                        if idx < total - 1 and self._can_continue():
                            await asyncio.sleep(
                                _human_delay(config.NAVIGATION_DELAY_MIN, config.NAVIGATION_DELAY_MAX)
                            )

            except Exception as exc:
                final_status = "error"
                error_msg = str(exc)
                await self._log("ERROR", f"Target crawl error: {exc}")

            await self.worker.drain()

            if self.circuit_breaker.tripped:
                final_status = "circuit_breaker"
                error_msg = self.circuit_breaker.state.get("reason")
            elif self._stop_reason == "rate_limit":
                final_status = "rate_limited"
                error_msg = "Daily GraphQL cap reached."
            elif self._stop_requested:
                final_status = "stopped"
                error_msg = "Stopped by operator."

            if session.posts_by_id or session.comments_by_id:
                zip_filename = await self.worker.export_run_zip(session)
                await self._log("SUCCESS", f"Exported archive: ket-qua/{zip_filename}")
            else:
                await self._log("WARN", "No posts captured from target(s); skipping empty ZIP.")

            await self.db.finish_run(
                run_id=run_id,
                status=final_status,
                posts_saved=len(session.posts_by_id),
                comments_saved=len(session.comments_by_id),
                graphql_requests=session.graphql_requests,
                zip_filename=zip_filename,
                error_message=error_msg,
            )
            await self._emit_progress(
                run_id,
                "Discovery Test-Crawl" if is_discovery_test else "Focus Daily Crawl",
                len(targets),
                len(targets),
                f"Finished ({final_status})",
                status=final_status,
            )
            self.current_run = None
            await self._broadcast(
                {
                    "type": "run_finished",
                    "data": {
                        "run_id": run_id,
                        "status": final_status,
                        "zip_filename": zip_filename,
                    },
                }
            )

    async def _pre_run_guards(self) -> None:
        if self.circuit_breaker.tripped:
            raise RuntimeError(
                "Safety circuit breaker is tripped. Review the checkpoint alert and clear it manually before crawling."
            )
        if self.auth_status != "authenticated":
            raise RuntimeError("Not signed in to Facebook. Please complete 'Sign in to Facebook' first.")
        if self.is_busy():
            raise RuntimeError("Another browser task is already running.")
        usage = await self.db.get_today_usage()
        if usage["cap_reached"]:
            raise RuntimeError(
                f"Daily GraphQL request cap reached ({usage['graphql_requests']}/{usage['daily_cap']})."
            )
