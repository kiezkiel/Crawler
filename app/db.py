"""SQLite persistence layer for state, deduplication, keyword rotation, and rate limiting."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiosqlite

from app import config


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_now_iso() -> str:
    return _utc_now().isoformat()


def _today_local_str() -> str:
    return datetime.now().date().isoformat()


class Database:
    """Async SQLite repository backed by D:\\milo-crawler\\state.db."""

    def __init__(self, db_path: Path | None = None) -> None:
        self.db_path: Path = db_path or config.DB_PATH
        self._conn: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()

    async def init(self) -> None:
        """Open connection, enable WAL mode, create tables, and seed defaults."""
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(str(self.db_path))
        self._conn.row_factory = aiosqlite.Row

        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute("PRAGMA synchronous=NORMAL;")
        await self._conn.execute("PRAGMA foreign_keys=ON;")

        await self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS daily_usage (
                usage_date TEXT PRIMARY KEY,
                graphql_requests INTEGER NOT NULL DEFAULT 0,
                posts_collected INTEGER NOT NULL DEFAULT 0,
                comments_collected INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS rotation_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                next_index INTEGER NOT NULL DEFAULT 0,
                last_keyword_run_at TEXT,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS seen_posts (
                post_id TEXT PRIMARY KEY,
                source_type TEXT NOT NULL,
                source_value TEXT NOT NULL,
                url TEXT,
                author TEXT,
                group_or_page TEXT,
                created_timestamp INTEGER,
                first_seen_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_seen_posts_source
                ON seen_posts(source_type, source_value);

            CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY,
                run_type TEXT NOT NULL,
                status TEXT NOT NULL,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                keywords_json TEXT,
                target_url TEXT,
                collect_comments INTEGER NOT NULL DEFAULT 0,
                posts_saved INTEGER NOT NULL DEFAULT 0,
                comments_saved INTEGER NOT NULL DEFAULT 0,
                graphql_requests INTEGER NOT NULL DEFAULT 0,
                zip_filename TEXT,
                error_message TEXT
            );

            CREATE TABLE IF NOT EXISTS app_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS keywords (
                keyword TEXT PRIMARY KEY,
                role TEXT NOT NULL DEFAULT 'rotating',
                sort_order INTEGER NOT NULL,
                is_priority INTEGER NOT NULL DEFAULT 0,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS private_candidates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL UNIQUE,
                detected_name TEXT,
                reason TEXT NOT NULL,
                detected_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS focus_sources (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL UNIQUE,
                label TEXT NOT NULL,
                source_type TEXT NOT NULL DEFAULT 'group',
                enabled INTEGER NOT NULL DEFAULT 1,
                notes TEXT,
                last_crawled_at TEXT,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS group_scores (
                url TEXT PRIMARY KEY,
                source_name TEXT,
                source_type TEXT NOT NULL DEFAULT 'group',
                right_audience INTEGER NOT NULL DEFAULT 0,
                relevant_topics INTEGER NOT NULL DEFAULT 0,
                active INTEGER NOT NULL DEFAULT 0,
                limited_sales INTEGER NOT NULL DEFAULT 0,
                decision TEXT NOT NULL DEFAULT 'pending',
                notes TEXT,
                posts_found INTEGER NOT NULL DEFAULT 0,
                last_crawled_at TEXT,
                updated_at TEXT NOT NULL
            );
            """
        )

        now = _utc_now_iso()
        await self._seed_default_keywords(now)
        await self._conn.execute(
            """
            INSERT OR IGNORE INTO rotation_state (id, next_index, last_keyword_run_at, updated_at)
            VALUES (1, 0, NULL, ?)
            """,
            (now,),
        )
        await self._conn.execute(
            """
            INSERT OR IGNORE INTO app_state (key, value, updated_at)
            VALUES ('daily_cap', ?, ?)
            """,
            (str(config.DEFAULT_DAILY_CAP), now),
        )
        await self._conn.execute(
            """
            INSERT OR IGNORE INTO app_state (key, value, updated_at)
            VALUES ('circuit_breaker', ?, ?)
            """,
            (
                json.dumps(
                    {
                        "tripped": False,
                        "reason": None,
                        "screenshot": None,
                        "tripped_at": None,
                    }
                ),
                now,
            ),
        )
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    def _require_conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database has not been initialized.")
        return self._conn

    async def get_daily_cap(self) -> int:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT value FROM app_state WHERE key = 'daily_cap'"
            )
            row = await cursor.fetchone()
            if not row:
                return config.DEFAULT_DAILY_CAP
            try:
                return max(config.MIN_DAILY_CAP, min(config.MAX_DAILY_CAP, int(row["value"])))
            except (TypeError, ValueError):
                return config.DEFAULT_DAILY_CAP

    async def set_daily_cap(self, cap: int) -> int:
        clamped = max(config.MIN_DAILY_CAP, min(config.MAX_DAILY_CAP, int(cap)))
        conn = self._require_conn()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO app_state (key, value, updated_at)
                VALUES ('daily_cap', ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (str(clamped), _utc_now_iso()),
            )
            await conn.commit()
        return clamped

    async def get_today_usage(self) -> dict[str, Any]:
        conn = self._require_conn()
        today = _today_local_str()
        async with self._lock:
            cap_cursor = await conn.execute(
                "SELECT value FROM app_state WHERE key = 'daily_cap'"
            )
            cap_row = await cap_cursor.fetchone()
            daily_cap = int(cap_row["value"]) if cap_row else config.DEFAULT_DAILY_CAP

            cursor = await conn.execute(
                """
                SELECT usage_date, graphql_requests, posts_collected, comments_collected, updated_at
                FROM daily_usage WHERE usage_date = ?
                """,
                (today,),
            )
            row = await cursor.fetchone()

        gql_count = int(row["graphql_requests"]) if row else 0
        posts_count = int(row["posts_collected"]) if row else 0
        comments_count = int(row["comments_collected"]) if row else 0
        return {
            "usage_date": today,
            "graphql_requests": gql_count,
            "posts_collected": posts_count,
            "comments_collected": comments_count,
            "daily_cap": daily_cap,
            "remaining": max(0, daily_cap - gql_count),
            "cap_reached": gql_count >= daily_cap,
        }

    async def increment_graphql_request(self) -> dict[str, Any]:
        """Atomically increment today's GraphQL request count and return updated rate status."""
        conn = self._require_conn()
        today = _today_local_str()
        now = _utc_now_iso()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO daily_usage (usage_date, graphql_requests, posts_collected, comments_collected, updated_at)
                VALUES (?, 1, 0, 0, ?)
                ON CONFLICT(usage_date) DO UPDATE SET
                    graphql_requests = daily_usage.graphql_requests + 1,
                    updated_at = excluded.updated_at
                """,
                (today, now),
            )
            await conn.commit()

            cap_cursor = await conn.execute(
                "SELECT value FROM app_state WHERE key = 'daily_cap'"
            )
            cap_row = await cap_cursor.fetchone()
            daily_cap = int(cap_row["value"]) if cap_row else config.DEFAULT_DAILY_CAP

            usage_cursor = await conn.execute(
                "SELECT graphql_requests FROM daily_usage WHERE usage_date = ?",
                (today,),
            )
            usage_row = await usage_cursor.fetchone()
            gql_count = int(usage_row["graphql_requests"]) if usage_row else 1

        return {
            "usage_date": today,
            "graphql_requests": gql_count,
            "daily_cap": daily_cap,
            "remaining": max(0, daily_cap - gql_count),
            "cap_reached": gql_count >= daily_cap,
        }

    async def increment_collected_counts(self, posts_delta: int, comments_delta: int) -> None:
        if posts_delta == 0 and comments_delta == 0:
            return
        conn = self._require_conn()
        today = _today_local_str()
        now = _utc_now_iso()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO daily_usage (usage_date, graphql_requests, posts_collected, comments_collected, updated_at)
                VALUES (?, 0, ?, ?, ?)
                ON CONFLICT(usage_date) DO UPDATE SET
                    posts_collected = daily_usage.posts_collected + excluded.posts_collected,
                    comments_collected = daily_usage.comments_collected + excluded.comments_collected,
                    updated_at = excluded.updated_at
                """,
                (today, posts_delta, comments_delta, now),
            )
            await conn.commit()

    async def _seed_default_keywords(self, now: str) -> None:
        conn = self._require_conn()
        cursor = await conn.execute("SELECT COUNT(*) AS cnt FROM keywords")
        row = await cursor.fetchone()
        if row and int(row["cnt"]) > 0:
            return
        await conn.execute(
            """
            INSERT INTO keywords (keyword, role, sort_order, is_priority, enabled, created_at)
            VALUES (?, 'anchor', 0, 1, 1, ?)
            """,
            (config.ANCHOR_KEYWORD, now),
        )
        for idx, kw in enumerate(config.ROTATING_KEYWORDS, start=1):
            await conn.execute(
                """
                INSERT INTO keywords (keyword, role, sort_order, is_priority, enabled, created_at)
                VALUES (?, 'rotating', ?, 0, 1, ?)
                """,
                (kw, idx, now),
            )

    async def _get_rotating_keywords_locked(self) -> list[dict[str, Any]]:
        conn = self._require_conn()
        cursor = await conn.execute(
            """
            SELECT keyword, role, sort_order, is_priority, enabled, created_at
            FROM keywords
            WHERE role = 'rotating' AND enabled = 1
            ORDER BY sort_order ASC, created_at ASC
            """
        )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    async def get_rotation_preview(self) -> dict[str, Any]:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT next_index, last_keyword_run_at, updated_at FROM rotation_state WHERE id = 1"
            )
            row = await cursor.fetchone()
            rotating_rows = await self._get_rotating_keywords_locked()
            anchor_cursor = await conn.execute(
                "SELECT keyword FROM keywords WHERE role = 'anchor' ORDER BY sort_order ASC LIMIT 1"
            )
            anchor_row = await anchor_cursor.fetchone()

        anchor_kw = str(anchor_row["keyword"]) if anchor_row else config.ANCHOR_KEYWORD
        total_rotating = len(rotating_rows)
        next_index = int(row["next_index"]) % total_rotating if (row and total_rotating > 0) else 0
        last_run_at = row["last_keyword_run_at"] if row else None

        batch_count = min(config.DAILY_ROTATING_COUNT, total_rotating)
        todays_rotating_indices = {
            (next_index + offset) % total_rotating
            for offset in range(batch_count)
        } if total_rotating > 0 else set()
        todays_rotating = [
            rotating_rows[(next_index + offset) % total_rotating]["keyword"]
            for offset in range(batch_count)
        ] if total_rotating > 0 else []
        todays_keywords = [anchor_kw, *todays_rotating]

        keywords_status: list[dict[str, Any]] = [
            {
                "keyword": anchor_kw,
                "role": "anchor",
                "index": -1,
                "is_priority": True,
                "batch_position": 0,
            }
        ]
        # Map index -> position in today's batch (1..7)
        batch_pos_map = {
            (next_index + offset) % total_rotating: offset + 1
            for offset in range(batch_count)
        } if total_rotating > 0 else {}

        for idx, kw_row in enumerate(rotating_rows):
            keywords_status.append(
                {
                    "keyword": kw_row["keyword"],
                    "role": "today" if idx in todays_rotating_indices else "queued",
                    "index": idx,
                    "is_priority": bool(kw_row["is_priority"]),
                    "batch_position": batch_pos_map.get(idx),
                }
            )

        cooldown_remaining = 0
        if last_run_at:
            try:
                last_dt = datetime.fromisoformat(last_run_at)
                if last_dt.tzinfo is None:
                    last_dt = last_dt.replace(tzinfo=timezone.utc)
                elapsed = (_utc_now() - last_dt).total_seconds()
                cooldown_remaining = max(0, int(config.GROUP_COOLDOWN_SECONDS - elapsed))
            except ValueError:
                cooldown_remaining = 0

        return {
            "next_index": next_index,
            "total_rotating": total_rotating,
            "total_keywords": 1 + total_rotating,
            "todays_keywords": todays_keywords,
            "keywords_status": keywords_status,
            "last_keyword_run_at": last_run_at,
            "cooldown_remaining_seconds": cooldown_remaining,
            "cooldown_active": cooldown_remaining > 0,
        }

    async def advance_rotation(self, steps: int = 1, update_last_run_at: bool = True) -> int:
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            rotating_rows = await self._get_rotating_keywords_locked()
            total_rotating = max(1, len(rotating_rows))
            cursor = await conn.execute(
                "SELECT next_index, last_keyword_run_at FROM rotation_state WHERE id = 1"
            )
            row = await cursor.fetchone()
            current = int(row["next_index"]) if row else 0
            new_index = (current + steps) % total_rotating
            last_run = now if update_last_run_at else (row["last_keyword_run_at"] if row else None)
            await conn.execute(
                """
                UPDATE rotation_state
                SET next_index = ?, last_keyword_run_at = ?, updated_at = ?
                WHERE id = 1
                """,
                (new_index, last_run, now),
            )
            await conn.commit()
        return new_index

    async def add_keyword(self, keyword: str, prioritize: bool = False) -> dict[str, Any]:
        clean = " ".join(keyword.strip().split())
        if not clean:
            raise ValueError("Keyword cannot be empty.")
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT keyword, role FROM keywords WHERE LOWER(keyword) = LOWER(?)",
                (clean,),
            )
            existing = await cursor.fetchone()
            if existing:
                if existing["role"] == "anchor":
                    return {"keyword": existing["keyword"], "action": "exists_anchor"}
                if prioritize:
                    await self._prioritize_keyword_locked(existing["keyword"])
                return {"keyword": existing["keyword"], "action": "updated"}

            rotating_rows = await self._get_rotating_keywords_locked()
            max_order = max((int(r["sort_order"]) for r in rotating_rows), default=0)
            await conn.execute(
                """
                INSERT INTO keywords (keyword, role, sort_order, is_priority, enabled, created_at)
                VALUES (?, 'rotating', ?, ?, 1, ?)
                """,
                (clean, max_order + 1, 1 if prioritize else 0, now),
            )
            if prioritize:
                await self._prioritize_keyword_locked(clean)
            await conn.commit()
        return {"keyword": clean, "action": "added"}

    async def _prioritize_keyword_locked(self, keyword: str) -> None:
        """Place a rotating keyword directly at next_index so it runs in the very next batch."""
        conn = self._require_conn()
        rot_cursor = await conn.execute("SELECT next_index FROM rotation_state WHERE id = 1")
        rot_row = await rot_cursor.fetchone()
        rotating_rows = await self._get_rotating_keywords_locked()
        names = [r["keyword"] for r in rotating_rows]
        if keyword not in names:
            return
        total = len(names)
        insert_pos = int(rot_row["next_index"]) % total if (rot_row and total > 0) else 0
        names.remove(keyword)
        insert_pos = min(insert_pos, len(names))
        names.insert(insert_pos, keyword)

        for idx, name in enumerate(names, start=1):
            await conn.execute(
                "UPDATE keywords SET sort_order = ?, is_priority = CASE WHEN keyword = ? THEN 1 ELSE is_priority END WHERE keyword = ?",
                (idx, keyword, name),
            )

    async def prioritize_keyword(self, keyword: str) -> bool:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT keyword, role FROM keywords WHERE keyword = ?", (keyword,)
            )
            row = await cursor.fetchone()
            if not row or row["role"] == "anchor":
                return False
            await self._prioritize_keyword_locked(keyword)
            await conn.commit()
        return True

    async def remove_keyword(self, keyword: str) -> bool:
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT role FROM keywords WHERE keyword = ?", (keyword,)
            )
            row = await cursor.fetchone()
            if not row or row["role"] == "anchor":
                return False
            await conn.execute("DELETE FROM keywords WHERE keyword = ?", (keyword,))
            rotating_rows = await self._get_rotating_keywords_locked()
            for idx, r in enumerate(rotating_rows, start=1):
                await conn.execute(
                    "UPDATE keywords SET sort_order = ? WHERE keyword = ?",
                    (idx, r["keyword"]),
                )
            total = len(rotating_rows)
            rot_cursor = await conn.execute("SELECT next_index FROM rotation_state WHERE id = 1")
            rot_row = await rot_cursor.fetchone()
            curr_idx = int(rot_row["next_index"]) if rot_row else 0
            new_idx = (curr_idx % total) if total > 0 else 0
            await conn.execute(
                "UPDATE rotation_state SET next_index = ?, updated_at = ? WHERE id = 1",
                (new_idx, now),
            )
            await conn.commit()
        return True

    async def upsert_private_candidate(
        self, url: str, detected_name: str | None, reason: str
    ) -> dict[str, Any]:
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO private_candidates (url, detected_name, reason, detected_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    detected_name = COALESCE(excluded.detected_name, private_candidates.detected_name),
                    reason = excluded.reason,
                    detected_at = excluded.detected_at
                """,
                (url, detected_name, reason, now),
            )
            await conn.commit()
            cursor = await conn.execute(
                "SELECT * FROM private_candidates WHERE url = ?", (url,)
            )
            row = await cursor.fetchone()
        return dict(row) if row else {"url": url, "detected_name": detected_name, "reason": reason}

    async def list_private_candidates(self) -> list[dict[str, Any]]:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT * FROM private_candidates ORDER BY detected_at DESC"
            )
            rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    async def delete_private_candidate(self, candidate_id: int) -> bool:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "DELETE FROM private_candidates WHERE id = ?", (candidate_id,)
            )
            await conn.commit()
            return cursor.rowcount > 0

    async def list_focus_sources(self) -> list[dict[str, Any]]:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT * FROM focus_sources ORDER BY created_at DESC"
            )
            rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    async def add_focus_source(
        self,
        url: str,
        label: str,
        source_type: str = "group",
        notes: str | None = None,
    ) -> dict[str, Any]:
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO focus_sources (url, label, source_type, enabled, notes, created_at)
                VALUES (?, ?, ?, 1, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    label = excluded.label,
                    source_type = excluded.source_type,
                    notes = COALESCE(excluded.notes, focus_sources.notes)
                """,
                (url, label.strip() or url, source_type, notes, now),
            )
            await conn.commit()
            cursor = await conn.execute("SELECT * FROM focus_sources WHERE url = ?", (url,))
            row = await cursor.fetchone()
        return dict(row)

    async def toggle_focus_source(self, source_id: int, enabled: bool) -> bool:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "UPDATE focus_sources SET enabled = ? WHERE id = ?",
                (1 if enabled else 0, source_id),
            )
            await conn.commit()
            return cursor.rowcount > 0

    async def remove_focus_source(self, source_id: int) -> bool:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "DELETE FROM focus_sources WHERE id = ?", (source_id,)
            )
            await conn.commit()
            return cursor.rowcount > 0

    async def get_focus_sources_by_ids(self, source_ids: list[int] | None = None) -> list[dict[str, Any]]:
        conn = self._require_conn()
        async with self._lock:
            if source_ids:
                placeholders = ",".join("?" for _ in source_ids)
                cursor = await conn.execute(
                    f"SELECT * FROM focus_sources WHERE id IN ({placeholders}) ORDER BY id ASC",
                    tuple(source_ids),
                )
            else:
                cursor = await conn.execute(
                    "SELECT * FROM focus_sources WHERE enabled = 1 ORDER BY id ASC"
                )
            rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    async def mark_focus_source_crawled(self, url: str) -> None:
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            await conn.execute(
                "UPDATE focus_sources SET last_crawled_at = ? WHERE url = ?",
                (now, url),
            )
            await conn.commit()

    async def upsert_group_candidate(
        self,
        url: str,
        source_name: str | None = None,
        source_type: str = "group",
        posts_found: int = 0,
    ) -> dict[str, Any]:
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO group_scores (
                    url, source_name, source_type, posts_found, last_crawled_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    source_name = COALESCE(excluded.source_name, group_scores.source_name),
                    source_type = excluded.source_type,
                    posts_found = MAX(group_scores.posts_found, excluded.posts_found),
                    last_crawled_at = excluded.last_crawled_at,
                    updated_at = excluded.updated_at
                """,
                (url, source_name, source_type, posts_found, now, now),
            )
            await conn.commit()
            cursor = await conn.execute("SELECT * FROM group_scores WHERE url = ?", (url,))
            row = await cursor.fetchone()
        return dict(row)

    async def update_group_score(
        self,
        url: str,
        right_audience: bool,
        relevant_topics: bool,
        active: bool,
        limited_sales: bool,
        decision: str = "pending",
        notes: str | None = None,
        source_name: str | None = None,
        source_type: str | None = None,
    ) -> dict[str, Any]:
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO group_scores (
                    url, source_name, source_type, right_audience, relevant_topics,
                    active, limited_sales, decision, notes, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    source_name = COALESCE(excluded.source_name, group_scores.source_name),
                    source_type = COALESCE(excluded.source_type, group_scores.source_type),
                    right_audience = excluded.right_audience,
                    relevant_topics = excluded.relevant_topics,
                    active = excluded.active,
                    limited_sales = excluded.limited_sales,
                    decision = excluded.decision,
                    notes = excluded.notes,
                    updated_at = excluded.updated_at
                """,
                (
                    url,
                    source_name,
                    source_type or "group",
                    1 if right_audience else 0,
                    1 if relevant_topics else 0,
                    1 if active else 0,
                    1 if limited_sales else 0,
                    decision,
                    notes,
                    now,
                ),
            )
            await conn.commit()
            cursor = await conn.execute("SELECT * FROM group_scores WHERE url = ?", (url,))
            row = await cursor.fetchone()
        return dict(row)

    async def list_group_scores(self) -> list[dict[str, Any]]:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT * FROM group_scores ORDER BY updated_at DESC"
            )
            rows = await cursor.fetchall()
        results: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["score_total"] = (
                int(d.get("right_audience", 0))
                + int(d.get("relevant_topics", 0))
                + int(d.get("active", 0))
                + int(d.get("limited_sales", 0))
            )
            results.append(d)
        return results

    async def get_handoff_records(self) -> list[dict[str, Any]]:
        scores = await self.list_group_scores()
        return [
            {
                "source_name": item.get("source_name") or item["url"],
                "source_type": item.get("source_type", "group"),
                "url": item["url"],
                "right_audience": bool(item.get("right_audience")),
                "relevant_topics": bool(item.get("relevant_topics")),
                "active": bool(item.get("active")),
                "limited_sales": bool(item.get("limited_sales")),
                "score_total": item["score_total"],
                "decision": item.get("decision", "pending"),
                "posts_found": item.get("posts_found", 0),
                "last_crawled_at": item.get("last_crawled_at"),
                "notes": item.get("notes") or "",
                "updated_at": item.get("updated_at"),
            }
            for item in scores
        ]

    async def record_keyword_run_timestamp(self) -> None:
        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            await conn.execute(
                """
                UPDATE rotation_state
                SET last_keyword_run_at = ?, updated_at = ?
                WHERE id = 1
                """,
                (now, now),
            )
            await conn.commit()

    async def upsert_seen_post(
        self, post: dict[str, Any], source_type: str, source_value: str
    ) -> bool:
        """Insert a post into seen_posts if unseen; return True when newly added."""
        post_id = str(post.get("post_id") or "").strip()
        if not post_id:
            return False

        conn = self._require_conn()
        now = _utc_now_iso()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT 1 FROM seen_posts WHERE post_id = ?", (post_id,)
            )
            exists = await cursor.fetchone() is not None
            if exists:
                await conn.execute(
                    "UPDATE seen_posts SET last_seen_at = ? WHERE post_id = ?",
                    (now, post_id),
                )
                await conn.commit()
                return False

            await conn.execute(
                """
                INSERT INTO seen_posts (
                    post_id, source_type, source_value, url, author,
                    group_or_page, created_timestamp, first_seen_at, last_seen_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    post_id,
                    source_type,
                    source_value,
                    post.get("url"),
                    post.get("author"),
                    post.get("group_or_page"),
                    post.get("timestamp"),
                    now,
                    now,
                ),
            )
            await conn.commit()
        return True

    async def get_seen_posts_count(self) -> int:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute("SELECT COUNT(*) AS cnt FROM seen_posts")
            row = await cursor.fetchone()
            return int(row["cnt"]) if row else 0

    async def create_run(
        self,
        run_id: str,
        run_type: str,
        keywords: list[str] | None = None,
        target_url: str | None = None,
        collect_comments: bool = False,
    ) -> None:
        conn = self._require_conn()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO runs (
                    run_id, run_type, status, started_at, keywords_json,
                    target_url, collect_comments
                )
                VALUES (?, ?, 'running', ?, ?, ?, ?)
                """,
                (
                    run_id,
                    run_type,
                    _utc_now_iso(),
                    json.dumps(keywords, ensure_ascii=False) if keywords is not None else None,
                    target_url,
                    1 if collect_comments else 0,
                ),
            )
            await conn.commit()

    async def finish_run(
        self,
        run_id: str,
        status: str,
        posts_saved: int,
        comments_saved: int,
        graphql_requests: int,
        zip_filename: str | None = None,
        error_message: str | None = None,
    ) -> None:
        conn = self._require_conn()
        async with self._lock:
            await conn.execute(
                """
                UPDATE runs
                SET status = ?,
                    finished_at = ?,
                    posts_saved = ?,
                    comments_saved = ?,
                    graphql_requests = ?,
                    zip_filename = ?,
                    error_message = ?
                WHERE run_id = ?
                """,
                (
                    status,
                    _utc_now_iso(),
                    posts_saved,
                    comments_saved,
                    graphql_requests,
                    zip_filename,
                    error_message,
                    run_id,
                ),
            )
            await conn.commit()

    async def get_recent_runs(self, limit: int = 15) -> list[dict[str, Any]]:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT * FROM runs ORDER BY started_at DESC LIMIT ?", (limit,)
            )
            rows = await cursor.fetchall()
        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            if item.get("keywords_json"):
                try:
                    item["keywords"] = json.loads(item["keywords_json"])
                except json.JSONDecodeError:
                    item["keywords"] = []
            else:
                item["keywords"] = []
            results.append(item)
        return results

    async def get_circuit_breaker_state(self) -> dict[str, Any]:
        conn = self._require_conn()
        async with self._lock:
            cursor = await conn.execute(
                "SELECT value FROM app_state WHERE key = 'circuit_breaker'"
            )
            row = await cursor.fetchone()
        if not row:
            return {"tripped": False, "reason": None, "screenshot": None, "tripped_at": None}
        try:
            data = json.loads(row["value"])
            return {
                "tripped": bool(data.get("tripped", False)),
                "reason": data.get("reason"),
                "screenshot": data.get("screenshot"),
                "tripped_at": data.get("tripped_at"),
            }
        except json.JSONDecodeError:
            return {"tripped": False, "reason": None, "screenshot": None, "tripped_at": None}

    async def trip_circuit_breaker(
        self, reason: str, screenshot_filename: str | None = None
    ) -> dict[str, Any]:
        state = {
            "tripped": True,
            "reason": reason,
            "screenshot": screenshot_filename,
            "tripped_at": _utc_now_iso(),
        }
        conn = self._require_conn()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO app_state (key, value, updated_at)
                VALUES ('circuit_breaker', ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (json.dumps(state), _utc_now_iso()),
            )
            await conn.commit()
        return state

    async def clear_circuit_breaker(self) -> dict[str, Any]:
        state = {
            "tripped": False,
            "reason": None,
            "screenshot": None,
            "tripped_at": None,
        }
        conn = self._require_conn()
        async with self._lock:
            await conn.execute(
                """
                INSERT INTO app_state (key, value, updated_at)
                VALUES ('circuit_breaker', ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (json.dumps(state), _utc_now_iso()),
            )
            await conn.commit()
        return state
