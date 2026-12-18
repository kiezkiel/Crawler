"""Async background worker queue for GraphQL parsing, deduplication, SQLite writes, and ZIP packaging."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Awaitable, Callable

from app import config
from app.interceptor import parse_graphql_payload

if TYPE_CHECKING:
    from app.circuit_breaker import CircuitBreaker
    from app.db import Database


@dataclass(slots=True)
class RawGraphQLJob:
    run_id: str
    source_type: str  # "keyword" | "group" | "page" | "profile"
    source_value: str
    source_label: str
    target_url: str
    raw_text: str
    dedupe_against_history: bool = True


@dataclass
class RunSession:
    run_id: str
    run_type: str
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    posts_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    comments_by_id: dict[str, dict[str, Any]] = field(default_factory=dict)
    new_db_posts: int = 0
    graphql_requests: int = 0
    target_stats: dict[str, dict[str, Any]] = field(default_factory=dict)
    detected_private_urls: set[str] = field(default_factory=set)
    detected_sources: dict[str, dict[str, str]] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


class WorkerPipeline:
    """Consumes raw GraphQL payloads off the browser thread/loop and writes deduplicated exports."""

    def __init__(
        self,
        db: Database,
        circuit_breaker: CircuitBreaker,
        log_fn: Callable[[str, str], Awaitable[None]],
        broadcast_fn: Callable[[dict[str, Any]], Awaitable[None]],
        on_safety_trip: Callable[[str], Awaitable[None]],
    ) -> None:
        self.db = db
        self.circuit_breaker = circuit_breaker
        self._log = log_fn
        self._broadcast = broadcast_fn
        self._on_safety_trip = on_safety_trip

        self._queue: asyncio.Queue[RawGraphQLJob] = asyncio.Queue()
        self._worker_task: asyncio.Task[None] | None = None
        self._runs: dict[str, RunSession] = {}
        self._running = False

    def start(self) -> None:
        if self._worker_task is None or self._worker_task.done():
            self._running = True
            self._worker_task = asyncio.create_task(self._consume_loop(), name="graphql-worker")

    async def stop(self) -> None:
        self._running = False
        if self._worker_task is not None:
            self._worker_task.cancel()
            try:
                await self._worker_task
            except asyncio.CancelledError:
                pass
            self._worker_task = None

    def register_run(self, session: RunSession) -> None:
        self._runs[session.run_id] = session

    def get_run(self, run_id: str) -> RunSession | None:
        return self._runs.get(run_id)

    def enqueue(self, job: RawGraphQLJob) -> None:
        self._queue.put_nowait(job)

    async def drain(self, timeout: float = 20.0) -> None:
        if self._queue.empty():
            return
        try:
            await asyncio.wait_for(self._queue.join(), timeout=timeout)
        except asyncio.TimeoutError:
            await self._log("WARN", "Worker queue drain timed out; finalizing collected records.")

    async def _consume_loop(self) -> None:
        while self._running:
            job = await self._queue.get()
            try:
                await self._process_job(job)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await self._log("ERROR", f"Worker failed processing GraphQL chunk: {exc}")
            finally:
                self._queue.task_done()

    async def _process_job(self, job: RawGraphQLJob) -> None:
        session = self._runs.get(job.run_id)
        if session is None:
            return

        parsed = await asyncio.to_thread(parse_graphql_payload, job.raw_text)

        if parsed.errors:
            err_reason = self.circuit_breaker.check_graphql_errors(parsed.errors)
            if err_reason:
                await self._on_safety_trip(err_reason)
                return

        if parsed.group_privacy == "private" and job.source_type == "group":
            session.detected_private_urls.add(job.target_url)

        if parsed.detected_source_name or parsed.detected_source_type:
            existing_meta = session.detected_sources.setdefault(job.target_url, {})
            if parsed.detected_source_name and not existing_meta.get("source_name"):
                existing_meta["source_name"] = parsed.detected_source_name
            if parsed.detected_source_type:
                existing_meta["source_type"] = parsed.detected_source_type

        posts_added = 0
        comments_added = 0

        for post in parsed.posts:
            pid = post["post_id"]
            enriched = {
                **post,
                "discovered_via_type": job.source_type,
                "discovered_via": job.source_value,
                "target_url": job.target_url,
            }
            if job.source_type in {"group", "page", "profile"} and not enriched.get("source_type"):
                enriched["source_type"] = job.source_type

            is_new_in_db = await self.db.upsert_seen_post(
                enriched, source_type=job.source_type, source_value=job.source_value
            )
            if is_new_in_db:
                session.new_db_posts += 1

            # Keyword flow deduplicates against historical seen_posts; Target/Focus keeps run-local unique posts
            if job.dedupe_against_history and not is_new_in_db and pid not in session.posts_by_id:
                continue

            if pid not in session.posts_by_id:
                session.posts_by_id[pid] = enriched
                posts_added += 1
                target_bucket = session.target_stats.setdefault(
                    job.target_url, {"posts": 0, "comments": 0}
                )
                target_bucket["posts"] += 1
            else:
                # Merge richer metadata if a subsequent payload brings counts/text
                existing = session.posts_by_id[pid]
                if not existing.get("text") and enriched.get("text"):
                    existing["text"] = enriched["text"]
                for count_key in ("reaction_count", "comment_count", "share_count"):
                    if int(enriched.get(count_key) or 0) > int(existing.get(count_key) or 0):
                        existing[count_key] = enriched[count_key]

        for comment in parsed.comments:
            cid = comment["comment_id"]
            if cid not in session.comments_by_id:
                enriched_comment = {
                    **comment,
                    "discovered_via_type": job.source_type,
                    "discovered_via": job.source_value,
                    "target_url": job.target_url,
                }
                session.comments_by_id[cid] = enriched_comment
                comments_added += 1
                target_bucket = session.target_stats.setdefault(
                    job.target_url, {"posts": 0, "comments": 0}
                )
                target_bucket["comments"] += 1

        if posts_added or comments_added:
            await self.db.increment_collected_counts(posts_added, comments_added)
            await self._log(
                "GRAPHQL",
                f"[{job.source_label}] +{posts_added} posts, +{comments_added} comments "
                f"(run total: {len(session.posts_by_id)} posts / {len(session.comments_by_id)} comments)",
            )
            await self._broadcast(
                {
                    "type": "run_counts",
                    "data": {
                        "run_id": session.run_id,
                        "posts": len(session.posts_by_id),
                        "comments": len(session.comments_by_id),
                    },
                }
            )

    @staticmethod
    def _dicts_to_csv_bytes(rows: list[dict[str, Any]], fieldnames: list[str]) -> bytes:
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
        # UTF-8 with BOM so Windows Excel renders Vietnamese diacritics properly
        return buf.getvalue().encode("utf-8-sig")

    async def export_run_zip(self, session: RunSession) -> str:
        """Package posts, comments, handoff scorer records, and summary into D:\\milo-crawler\\ket-qua\\."""
        config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"milo_{session.run_type}_{ts}.zip"
        zip_path = config.OUTPUT_DIR / filename

        posts = sorted(
            session.posts_by_id.values(),
            key=lambda p: p.get("timestamp") or 0,
            reverse=True,
        )
        comments = sorted(
            session.comments_by_id.values(),
            key=lambda c: c.get("timestamp") or 0,
            reverse=True,
        )
        handoff_records = await self.db.get_handoff_records()

        summary = {
            "run_id": session.run_id,
            "run_type": session.run_type,
            "started_at": session.started_at,
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "posts_count": len(posts),
            "comments_count": len(comments),
            "new_db_posts": session.new_db_posts,
            "graphql_requests": session.graphql_requests,
            "target_stats": session.target_stats,
            "detected_sources": session.detected_sources,
            "detected_private_urls": sorted(session.detected_private_urls),
            "handoff_candidates_count": len(handoff_records),
        }

        post_fields = [
            "post_id",
            "created_at",
            "timestamp",
            "author",
            "author_url",
            "source_name",
            "source_type",
            "group_or_page",
            "url",
            "reaction_count",
            "comment_count",
            "share_count",
            "discovered_via_type",
            "discovered_via",
            "target_url",
            "text",
        ]
        comment_fields = [
            "comment_id",
            "post_id",
            "created_at",
            "timestamp",
            "author",
            "author_url",
            "reaction_count",
            "discovered_via_type",
            "discovered_via",
            "target_url",
            "text",
        ]
        handoff_fields = [
            "source_name",
            "source_type",
            "url",
            "right_audience",
            "relevant_topics",
            "active",
            "limited_sales",
            "score_total",
            "decision",
            "posts_found",
            "last_crawled_at",
            "notes",
            "updated_at",
        ]

        def write_zip() -> None:
            with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.writestr("posts.json", json.dumps(posts, ensure_ascii=False, indent=2))
                zf.writestr("posts.csv", self._dicts_to_csv_bytes(posts, post_fields))
                zf.writestr("comments.json", json.dumps(comments, ensure_ascii=False, indent=2))
                zf.writestr("comments.csv", self._dicts_to_csv_bytes(comments, comment_fields))
                zf.writestr(
                    "handoff_candidates.json",
                    json.dumps(handoff_records, ensure_ascii=False, indent=2),
                )
                zf.writestr(
                    "handoff_candidates.csv",
                    self._dicts_to_csv_bytes(handoff_records, handoff_fields),
                )
                zf.writestr("summary.json", json.dumps(summary, ensure_ascii=False, indent=2))

        await asyncio.to_thread(write_zip)
        return filename

    async def export_handoff_only_zip(self) -> str:
        """Create a standalone 4-criteria handoff ZIP in ket-qua/ for Jimmy & Alex."""
        config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"milo_handoff_scores_{ts}.zip"
        zip_path = config.OUTPUT_DIR / filename

        handoff_records = await self.db.get_handoff_records()
        private_candidates = await self.db.list_private_candidates()
        handoff_fields = [
            "source_name",
            "source_type",
            "url",
            "right_audience",
            "relevant_topics",
            "active",
            "limited_sales",
            "score_total",
            "decision",
            "posts_found",
            "last_crawled_at",
            "notes",
            "updated_at",
        ]

        def write_zip() -> None:
            with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.writestr(
                    "handoff_candidates.json",
                    json.dumps(handoff_records, ensure_ascii=False, indent=2),
                )
                zf.writestr(
                    "handoff_candidates.csv",
                    self._dicts_to_csv_bytes(handoff_records, handoff_fields),
                )
                zf.writestr(
                    "private_candidates_rejected.json",
                    json.dumps(private_candidates, ensure_ascii=False, indent=2),
                )

        await asyncio.to_thread(write_zip)
        return filename


def list_zip_exports() -> list[dict[str, Any]]:
    """List all generated .zip archives inside D:\\milo-crawler\\ket-qua\\."""
    config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    items: list[dict[str, Any]] = []
    for path in config.OUTPUT_DIR.glob("*.zip"):
        if not path.is_file():
            continue
        stat = path.stat()
        items.append(
            {
                "filename": path.name,
                "size_bytes": stat.st_size,
                "created_at": datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc).isoformat(),
            }
        )
    items.sort(key=lambda x: x["created_at"], reverse=True)
    return items
