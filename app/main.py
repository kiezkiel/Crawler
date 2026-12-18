"""FastAPI backend, WebSocket live log hub, and REST API for MILO Social Listening Crawler."""

from __future__ import annotations

import asyncio
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app import config
from app.browser import BrowserManager
from app.circuit_breaker import CircuitBreaker
from app.db import Database
from app.url_utils import classify_facebook_url, parse_multiple_urls
from app.worker import WorkerPipeline, list_zip_exports


class LiveHub:
    """In-memory ring buffer + file logger + WebSocket fan-out."""

    def __init__(self, max_entries: int = 300) -> None:
        self._buffer: deque[dict[str, Any]] = deque(maxlen=max_entries)
        self._clients: set[WebSocket] = set()
        self._lock = asyncio.Lock()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        async with self._lock:
            self._clients.add(ws)

    async def disconnect(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients.discard(ws)

    def recent(self) -> list[dict[str, Any]]:
        return list(self._buffer)

    async def broadcast(self, event: dict[str, Any]) -> None:
        async with self._lock:
            clients = list(self._clients)
        dead: list[WebSocket] = []
        for ws in clients:
            try:
                await ws.send_json(event)
            except Exception:
                dead.append(ws)
        if dead:
            async with self._lock:
                for ws in dead:
                    self._clients.discard(ws)

    async def log(self, level: str, message: str) -> None:
        now = datetime.now(timezone.utc)
        entry = {
            "timestamp": now.isoformat(),
            "local_time": datetime.now().strftime("%H:%M:%S"),
            "level": level.upper(),
            "message": message,
        }
        self._buffer.append(entry)

        # Persist daily log strictly inside D:\milo-crawler\logs\
        try:
            config.LOGS_DIR.mkdir(parents=True, exist_ok=True)
            log_file = config.LOGS_DIR / f"crawler_{datetime.now().strftime('%Y%m%d')}.log"
            line = f"[{entry['local_time']}] [{entry['level']}] {message}\n"
            with log_file.open("a", encoding="utf-8") as fh:
                fh.write(line)
        except OSError:
            pass

        await self.broadcast({"type": "log", "data": entry})


class AppContainer:
    def __init__(self) -> None:
        self.db = Database()
        self.hub = LiveHub()
        self.circuit_breaker = CircuitBreaker(
            db=self.db,
            log_fn=self.hub.log,
            broadcast_fn=self.hub.broadcast,
        )
        self.worker = WorkerPipeline(
            db=self.db,
            circuit_breaker=self.circuit_breaker,
            log_fn=self.hub.log,
            broadcast_fn=self.hub.broadcast,
            on_safety_trip=self._handle_worker_safety_trip,
        )
        self.browser = BrowserManager(
            db=self.db,
            worker=self.worker,
            circuit_breaker=self.circuit_breaker,
            log_fn=self.hub.log,
            broadcast_fn=self.hub.broadcast,
        )

    async def _handle_worker_safety_trip(self, reason: str) -> None:
        await self.circuit_breaker.trip(reason, page=None)
        await self.browser.emergency_stop()


container = AppContainer()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    config.ensure_directories()
    await container.db.init()
    await container.circuit_breaker.sync_from_db()
    container.worker.start()
    await container.hub.log("INFO", f"MILO Crawler server ready. Storage root: {config.BASE_DIR}")
    asyncio.create_task(container.browser.startup_auth_check(), name="startup-auth-check")
    try:
        yield
    finally:
        if container.browser.is_busy():
            await container.browser.emergency_stop()
        await container.worker.stop()
        await container.db.close()


app = FastAPI(
    title="MILO Social Listening Crawler",
    version="2.0.0",
    lifespan=lifespan,
)

config.ensure_directories()
app.mount("/static", StaticFiles(directory=str(config.STATIC_DIR)), name="static")


# ------------------------------------------------------------------
# Request Schemas
# ------------------------------------------------------------------
class DailyCapUpdate(BaseModel):
    daily_cap: int = Field(..., ge=config.MIN_DAILY_CAP, le=config.MAX_DAILY_CAP)


class KeywordAddRequest(BaseModel):
    keyword: str = Field(..., min_length=1, max_length=120)
    prioritize: bool = False


class KeywordActionRequest(BaseModel):
    keyword: str = Field(..., min_length=1, max_length=120)


class KeywordCrawlRequest(BaseModel):
    collect_comments: bool = False


class ParseUrlsRequest(BaseModel):
    raw_urls: str = Field(..., min_length=1)


class TargetCrawlRequest(BaseModel):
    raw_urls: str = Field(..., min_length=1)
    mode: str = Field("discovery_test", pattern="^(discovery_test|focus_daily)$")
    collect_comments: bool = True
    force_cooldown_override: bool = False


class FocusSourceCreateRequest(BaseModel):
    url: str = Field(..., min_length=5)
    label: str | None = None
    notes: str | None = None


class FocusSourceToggleRequest(BaseModel):
    enabled: bool


class FocusCrawlRequest(BaseModel):
    source_ids: list[int] | None = None
    collect_comments: bool = True


class GroupScoreUpdateRequest(BaseModel):
    url: str = Field(..., min_length=5)
    source_name: str | None = None
    source_type: str | None = None
    right_audience: bool = False
    relevant_topics: bool = False
    active: bool = False
    limited_sales: bool = False
    decision: str = Field("pending", pattern="^(pending|approved_for_focus|watch|reject)$")
    notes: str | None = None


# ------------------------------------------------------------------
# Helper to gather full dashboard status snapshot
# ------------------------------------------------------------------
async def build_status_snapshot() -> dict[str, Any]:
    usage = await container.db.get_today_usage()
    rotation = await container.db.get_rotation_preview()
    cb = await container.circuit_breaker.sync_from_db()
    seen_total = await container.db.get_seen_posts_count()
    exports = list_zip_exports()
    return {
        "auth": container.browser.get_auth_state(),
        "usage": usage,
        "rotation": rotation,
        "circuit_breaker": cb,
        "busy": container.browser.is_busy(),
        "current_run": container.browser.current_run,
        "seen_posts_total": seen_total,
        "exports_count": len(exports),
        "storage_root": str(config.BASE_DIR),
    }


# ------------------------------------------------------------------
# UI & Health
# ------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
async def serve_dashboard() -> HTMLResponse:
    index_path = config.STATIC_DIR / "index.html"
    if not index_path.exists():
        return HTMLResponse("<h1>Dashboard assets not found in static/index.html</h1>", status_code=500)
    return HTMLResponse(index_path.read_text(encoding="utf-8"))


@app.get("/api/status")
async def get_status() -> dict[str, Any]:
    return await build_status_snapshot()


# ------------------------------------------------------------------
# Auth Gate Routes
# ------------------------------------------------------------------
@app.post("/api/auth/login")
async def auth_login() -> dict[str, Any]:
    try:
        return await container.browser.start_interactive_login()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/auth/verify")
async def auth_verify() -> dict[str, Any]:
    if container.browser.is_busy():
        raise HTTPException(status_code=409, detail="Browser is currently busy.")
    return await container.browser.verify_session()


@app.post("/api/auth/logout")
async def auth_logout() -> dict[str, Any]:
    try:
        return await container.browser.logout_clear_session()
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


# ------------------------------------------------------------------
# Rate Limit, Emergency Stop & Circuit Breaker
# ------------------------------------------------------------------
@app.post("/api/settings/daily-cap")
async def update_daily_cap(payload: DailyCapUpdate) -> dict[str, Any]:
    await container.db.set_daily_cap(payload.daily_cap)
    usage = await container.db.get_today_usage()
    await container.hub.log("INFO", f"Updated DAILY_CAP to {usage['daily_cap']} requests/day.")
    await container.hub.broadcast({"type": "usage_update", "data": usage})
    return usage


@app.post("/api/crawl/stop")
async def emergency_stop() -> dict[str, Any]:
    return await container.browser.emergency_stop()


@app.post("/api/circuit-breaker/clear")
async def clear_circuit_breaker() -> dict[str, Any]:
    return await container.circuit_breaker.clear()


@app.get("/api/logs/screenshots/{filename}")
async def get_checkpoint_screenshot(filename: str) -> FileResponse:
    safe_name = Path(filename).name
    if not safe_name.endswith(".png"):
        raise HTTPException(status_code=400, detail="Invalid screenshot filename.")
    target = (config.LOGS_DIR / safe_name).resolve()
    if target.parent != config.LOGS_DIR.resolve() or not target.exists():
        raise HTTPException(status_code=404, detail="Screenshot not found.")
    return FileResponse(path=str(target), media_type="image/png", filename=safe_name)


# ------------------------------------------------------------------
# Tab 1: Discovery Keyword Queue & Crawl
# ------------------------------------------------------------------
@app.get("/api/keywords")
async def get_keywords() -> dict[str, Any]:
    return await container.db.get_rotation_preview()


@app.post("/api/keywords")
async def add_keyword(payload: KeywordAddRequest) -> dict[str, Any]:
    try:
        res = await container.db.add_keyword(payload.keyword, prioritize=payload.prioritize)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    await container.hub.log(
        "INFO",
        f"Keyword queue updated: '{res['keyword']}' ({res['action']}, prioritize={payload.prioritize}).",
    )
    return await container.db.get_rotation_preview()


@app.post("/api/keywords/prioritize")
async def prioritize_keyword(payload: KeywordActionRequest) -> dict[str, Any]:
    ok = await container.db.prioritize_keyword(payload.keyword)
    if not ok:
        raise HTTPException(status_code=404, detail="Rotating keyword not found or is anchor.")
    await container.hub.log("INFO", f"Prioritized keyword '{payload.keyword}' to front of next batch.")
    return await container.db.get_rotation_preview()


@app.delete("/api/keywords")
async def delete_keyword(keyword: str = Query(..., min_length=1)) -> dict[str, Any]:
    ok = await container.db.remove_keyword(keyword)
    if not ok:
        raise HTTPException(status_code=400, detail="Cannot remove anchor keyword 'milo' or unknown keyword.")
    await container.hub.log("INFO", f"Removed keyword '{keyword}' from discovery queue.")
    return await container.db.get_rotation_preview()


@app.post("/api/crawl/keywords")
async def start_keyword_crawl(payload: KeywordCrawlRequest) -> dict[str, Any]:
    try:
        return await container.browser.start_keyword_batch(
            collect_comments=payload.collect_comments
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


# ------------------------------------------------------------------
# Tab 2: Target URL Crawler, Focus Sources, Private Candidates & Scorer
# ------------------------------------------------------------------
@app.post("/api/targets/parse")
async def parse_target_urls(payload: ParseUrlsRequest) -> dict[str, Any]:
    targets, invalid = parse_multiple_urls(payload.raw_urls)
    return {"targets": targets, "invalid": invalid}


@app.post("/api/crawl/targets")
async def start_target_crawl(payload: TargetCrawlRequest) -> dict[str, Any]:
    targets, invalid = parse_multiple_urls(payload.raw_urls)
    if not targets:
        raise HTTPException(
            status_code=400,
            detail="No valid Facebook Group, Page, or Profile URLs detected.",
        )

    if payload.mode == "discovery_test" and not payload.force_cooldown_override:
        rotation = await container.db.get_rotation_preview()
        if rotation["cooldown_active"]:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "cooldown_warning",
                    "cooldown_remaining_seconds": rotation["cooldown_remaining_seconds"],
                    "message": (
                        f"1-hour cooldown active after last keyword run "
                        f"({rotation['cooldown_remaining_seconds'] // 60 + 1} min remaining)."
                    ),
                },
            )

    try:
        res = await container.browser.start_target_crawl(
            targets=targets,
            mode=payload.mode,
            collect_comments=payload.collect_comments,
        )
        res["invalid_urls"] = invalid
        return res
    except (RuntimeError, ValueError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/api/focus-sources")
async def list_focus_sources() -> list[dict[str, Any]]:
    return await container.db.list_focus_sources()


@app.post("/api/focus-sources")
async def add_focus_source(payload: FocusSourceCreateRequest) -> dict[str, Any]:
    classified = classify_facebook_url(payload.url)
    if not classified:
        raise HTTPException(status_code=400, detail="Invalid Facebook Group, Page, or Profile URL.")
    label = (payload.label or "").strip() or classified["identifier"]
    created = await container.db.add_focus_source(
        url=classified["url"],
        label=label,
        source_type=classified["source_type"],
        notes=payload.notes,
    )
    await container.hub.log(
        "INFO",
        f"Saved Focus source ({classified['source_type']}): {label} -> {classified['url']}",
    )
    return created


@app.patch("/api/focus-sources/{source_id}")
async def toggle_focus_source(source_id: int, payload: FocusSourceToggleRequest) -> dict[str, Any]:
    ok = await container.db.toggle_focus_source(source_id, payload.enabled)
    if not ok:
        raise HTTPException(status_code=404, detail="Focus source not found.")
    return {"id": source_id, "enabled": payload.enabled}


@app.delete("/api/focus-sources/{source_id}")
async def delete_focus_source(source_id: int) -> dict[str, Any]:
    ok = await container.db.remove_focus_source(source_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Focus source not found.")
    return {"deleted": True, "id": source_id}


@app.post("/api/crawl/focus")
async def start_focus_crawl(payload: FocusCrawlRequest) -> dict[str, Any]:
    sources = await container.db.get_focus_sources_by_ids(payload.source_ids)
    if not sources:
        raise HTTPException(
            status_code=400,
            detail="No enabled Focus sources selected. Add or enable at least one source first.",
        )
    targets = [
        {
            "url": s["url"],
            "source_type": s["source_type"],
            "identifier": s["label"],
            "label": s["label"],
        }
        for s in sources
    ]
    try:
        return await container.browser.start_target_crawl(
            targets=targets,
            mode="focus_daily",
            collect_comments=payload.collect_comments,
        )
    except (RuntimeError, ValueError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/api/private-candidates")
async def list_private_candidates() -> list[dict[str, Any]]:
    return await container.db.list_private_candidates()


@app.delete("/api/private-candidates/{candidate_id}")
async def delete_private_candidate(candidate_id: int) -> dict[str, Any]:
    ok = await container.db.delete_private_candidate(candidate_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Private candidate not found.")
    return {"deleted": True}


@app.get("/api/scores")
async def list_group_scores() -> list[dict[str, Any]]:
    return await container.db.list_group_scores()


@app.put("/api/scores")
async def update_group_score(payload: GroupScoreUpdateRequest) -> dict[str, Any]:
    classified = classify_facebook_url(payload.url)
    normalized_url = classified["url"] if classified else payload.url.strip()
    source_type = payload.source_type or (classified["source_type"] if classified else "group")
    updated = await container.db.update_group_score(
        url=normalized_url,
        right_audience=payload.right_audience,
        relevant_topics=payload.relevant_topics,
        active=payload.active,
        limited_sales=payload.limited_sales,
        decision=payload.decision,
        notes=payload.notes,
        source_name=payload.source_name,
        source_type=source_type,
    )
    return updated


@app.post("/api/scores/handoff-export")
async def export_handoff_pack() -> dict[str, Any]:
    filename = await container.worker.export_handoff_only_zip()
    await container.hub.log("SUCCESS", f"Generated 4-Criteria Handoff ZIP for Jimmy & Alex: ket-qua/{filename}")
    return {"filename": filename}


# ------------------------------------------------------------------
# Tab 3: Runs, Logs & ZIP Exports
# ------------------------------------------------------------------
@app.get("/api/runs")
async def get_recent_runs() -> list[dict[str, Any]]:
    return await container.db.get_recent_runs(limit=20)


@app.get("/api/exports")
async def get_exports() -> list[dict[str, Any]]:
    return list_zip_exports()


@app.get("/api/exports/{filename}")
async def download_export(filename: str) -> FileResponse:
    safe_name = Path(filename).name
    if not safe_name.endswith(".zip"):
        raise HTTPException(status_code=400, detail="Invalid export filename.")
    target = (config.OUTPUT_DIR / safe_name).resolve()
    if target.parent != config.OUTPUT_DIR.resolve() or not target.exists():
        raise HTTPException(status_code=404, detail="Export archive not found.")
    return FileResponse(path=str(target), media_type="application/zip", filename=safe_name)


@app.get("/api/logs/recent")
async def get_recent_logs() -> list[dict[str, Any]]:
    return container.hub.recent()


@app.websocket("/ws/logs")
async def websocket_logs(websocket: WebSocket) -> None:
    await container.hub.connect(websocket)
    try:
        snapshot = await build_status_snapshot()
        await websocket.send_json(
            {
                "type": "init",
                "data": {
                    "status": snapshot,
                    "logs": container.hub.recent(),
                },
            }
        )
        while True:
            # Keep connection alive; accept pings or noop client messages
            await websocket.receive_text()
    except WebSocketDisconnect:
        await container.hub.disconnect(websocket)
    except Exception:
        await container.hub.disconnect(websocket)
