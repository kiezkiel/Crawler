"""Automated tests for MILO Social Listening Crawler components and FastAPI endpoints."""

from __future__ import annotations

import asyncio
import json
import zipfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import config
from app.circuit_breaker import CircuitBreaker
from app.db import Database
from app.interceptor import parse_graphql_payload
from app.url_utils import classify_facebook_url, parse_multiple_urls
from app.worker import RawGraphQLJob, RunSession, WorkerPipeline


@pytest.fixture()
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    base = tmp_path / "milo-test"
    monkeypatch.setattr(config, "BASE_DIR", base)
    monkeypatch.setattr(config, "SESSION_PROFILE_DIR", base / "session_profile")
    monkeypatch.setattr(config, "OUTPUT_DIR", base / "ket-qua")
    monkeypatch.setattr(config, "LOGS_DIR", base / "logs")
    monkeypatch.setattr(config, "DB_PATH", base / "state.db")
    config.ensure_directories()
    return base


def test_url_classification_and_multi_parse() -> None:
    raw = """
    https://m.facebook.com/groups/mebimsua.vn/?fbclid=12345
    https://www.facebook.com/MILOVietnam/
    https://web.facebook.com/profile.php?id=1000123456789&mibextid=abc
    https://example.com/not-facebook
    """
    targets, invalid = parse_multiple_urls(raw)
    assert len(targets) == 3
    assert invalid == ["https://example.com/not-facebook"]

    by_type = {t["source_type"]: t for t in targets}
    assert by_type["group"]["url"] == "https://www.facebook.com/groups/mebimsua.vn"
    assert by_type["page"]["url"] == "https://www.facebook.com/MILOVietnam"
    assert by_type["profile"]["url"] == "https://www.facebook.com/profile.php?id=1000123456789"
    assert classify_facebook_url("https://www.facebook.com/people/Minh-Anh/1000999/")["source_type"] == "profile"


def test_graphql_interceptor_ndjson_and_privacy() -> None:
    story_chunk = {
        "data": {
            "node": {
                "__typename": "Story",
                "post_id": "987654321",
                "creation_time": 1765000000,
                "actors": [{"__typename": "User", "name": "Mẹ Bé Bơ", "url": "/mebebo"}],
                "to": {"__typename": "Group", "name": "Hội Mẹ Bỉm Sữa"},
                "wwwURL": "https://www.facebook.com/groups/mebimsua/posts/987654321/",
                "message": {"text": "Bé uống MILO lúa mạch có bị nóng trong không các mom?"},
                "feedback": {
                    "reaction_count": {"count": 42},
                    "total_comment_count": 15,
                    "share_count": {"count": 3},
                },
            }
        }
    }
    comment_chunk = {
        "data": {
            "node": {
                "__typename": "Comment",
                "legacy_fbid": "111222333",
                "author": {"name": "Lan Anh", "url": "/lananh"},
                "body": {"text": "Con mình uống mỗi sáng thấy hợp lắm."},
                "created_time": 1765001000,
                "feedback": {"reactors": {"count": 5}},
            }
        }
    }
    group_chunk = {
        "data": {
            "group": {
                "__typename": "Group",
                "name": "Nhóm Kín Test",
                "visibility": "PRIVATE",
            }
        }
    }

    raw_payload = (
        "for (;;);"
        + json.dumps(story_chunk, ensure_ascii=False)
        + "\n"
        + json.dumps(comment_chunk, ensure_ascii=False)
        + "\n"
        + json.dumps(group_chunk, ensure_ascii=False)
    )

    parsed = parse_graphql_payload(raw_payload)
    assert len(parsed.posts) == 1
    post = parsed.posts[0]
    assert post["post_id"] == "987654321"
    assert "MILO" in post["text"]
    assert post["author"] == "Mẹ Bé Bơ"
    assert post["group_or_page"] == "Hội Mẹ Bỉm Sữa"
    assert post["reaction_count"] == 42
    assert post["comment_count"] == 15
    assert post["share_count"] == 3

    assert len(parsed.comments) == 1
    assert parsed.comments[0]["comment_id"] == "111222333"
    assert parsed.group_privacy == "private"


def test_db_rotation_dynamic_keywords_and_cap(isolated_env: Path) -> None:
    async def _run() -> None:
        db = Database(isolated_env / "state.db")
        await db.init()

        rot = await db.get_rotation_preview()
        assert len(rot["todays_keywords"]) == 8
        assert rot["todays_keywords"][0] == "milo"
        assert rot["total_keywords"] == 16

        # Prioritize a new keyword spotted in Focus
        await db.add_keyword("sữa hạt cho bé", prioritize=True)
        rot2 = await db.get_rotation_preview()
        assert rot2["todays_keywords"][1] == "sữa hạt cho bé"

        # Advance rotation by 7 and confirm wrap/persistence
        await db.advance_rotation(steps=7)
        rot3 = await db.get_rotation_preview()
        assert rot3["next_index"] == 7
        assert rot3["todays_keywords"][0] == "milo"

        # Cannot remove anchor 'milo'
        assert await db.remove_keyword("milo") is False
        assert await db.remove_keyword("sữa hạt cho bé") is True

        # Daily cap enforcement
        await db.set_daily_cap(10)
        for _ in range(10):
            res = await db.increment_graphql_request()
        assert res["cap_reached"] is True
        assert res["graphql_requests"] == 10

        # Private candidate, Focus source, and 4-criteria scorer
        await db.upsert_private_candidate("https://www.facebook.com/groups/priv1", "Priv Group", "Private")
        assert len(await db.list_private_candidates()) == 1

        await db.add_focus_source("https://www.facebook.com/groups/pub1", "Public Mom Group", "group")
        assert len(await db.list_focus_sources()) == 1

        await db.update_group_score(
            url="https://www.facebook.com/groups/pub1",
            right_audience=True,
            relevant_topics=True,
            active=True,
            limited_sales=False,
            decision="approved_for_focus",
            notes="High quality parenting threads",
            source_name="Public Mom Group",
            source_type="group",
        )
        handoff = await db.get_handoff_records()
        assert len(handoff) == 1
        assert handoff[0]["score_total"] == 3
        assert handoff[0]["decision"] == "approved_for_focus"

        await db.close()

    asyncio.run(_run())


def test_worker_pipeline_dedupe_and_zip_export(isolated_env: Path) -> None:
    async def _run() -> None:
        db = Database(isolated_env / "state.db")
        await db.init()
        logs: list[tuple[str, str]] = []

        async def log_fn(lvl: str, msg: str) -> None:
            logs.append((lvl, msg))

        async def broadcast_fn(_ev: dict) -> None:
            pass

        cb = CircuitBreaker(db, log_fn=log_fn, broadcast_fn=broadcast_fn)

        async def on_trip(_reason: str) -> None:
            pass

        worker = WorkerPipeline(db, cb, log_fn, broadcast_fn, on_trip)
        worker.start()

        session = RunSession(run_id="run_test_1", run_type="discovery_keywords")
        worker.register_run(session)

        payload = json.dumps(
            {
                "data": {
                    "node": {
                        "__typename": "Story",
                        "post_id": "555111222",
                        "creation_time": 1765000000,
                        "actors": [{"name": "Mom A"}],
                        "message": {"text": "Review sữa milo cho bé"},
                        "wwwURL": "https://www.facebook.com/555111222",
                    }
                }
            }
        )
        worker.enqueue(
            RawGraphQLJob(
                run_id="run_test_1",
                source_type="keyword",
                source_value="milo",
                source_label="milo",
                target_url="https://www.facebook.com/search/posts/?q=milo",
                raw_text=payload,
            )
        )
        await worker.drain()
        zip_name = await worker.export_run_zip(session)
        zip_path = config.OUTPUT_DIR / zip_name
        assert zip_path.exists()

        with zipfile.ZipFile(zip_path, "r") as zf:
            names = set(zf.namelist())
            assert {
                "posts.json",
                "posts.csv",
                "comments.json",
                "comments.csv",
                "handoff_candidates.json",
                "handoff_candidates.csv",
                "summary.json",
            }.issubset(names)
            posts = json.loads(zf.read("posts.json").decode("utf-8"))
            assert len(posts) == 1
            assert posts[0]["post_id"] == "555111222"

        await worker.stop()
        await db.close()

    asyncio.run(_run())


def test_circuit_breaker_triggers() -> None:
    assert CircuitBreaker.check_url("https://www.facebook.com/checkpoint/12345") is not None
    assert CircuitBreaker.check_url("https://www.facebook.com/groups/milo") is None
    assert CircuitBreaker.check_graphql_errors([{"code": 1357004, "summary": "Session expired"}]) is not None


def test_fastapi_routes(isolated_env: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from app import main as main_mod

    # Prevent startup_auth_check from launching camoufox during unit test
    async def noop_auth_check() -> dict:
        return main_mod.container.browser.get_auth_state()

    monkeypatch.setattr(main_mod.container.browser, "startup_auth_check", noop_auth_check)
    main_mod.container.db = Database(isolated_env / "state.db")
    main_mod.container.circuit_breaker.db = main_mod.container.db
    main_mod.container.worker.db = main_mod.container.db
    main_mod.container.browser.db = main_mod.container.db

    with TestClient(main_mod.app) as client:
        r_home = client.get("/")
        assert r_home.status_code == 200
        assert "MILO Social Listening Crawler" in r_home.text

        r_status = client.get("/api/status")
        assert r_status.status_code == 200
        assert r_status.json()["usage"]["daily_cap"] == 150

        r_cap = client.post("/api/settings/daily-cap", json={"daily_cap": 200})
        assert r_cap.status_code == 200
        assert r_cap.json()["daily_cap"] == 200

        r_kw = client.post("/api/keywords", json={"keyword": "sữa tăng cân", "prioritize": True})
        assert r_kw.status_code == 200
        assert "sữa tăng cân" in r_kw.json()["todays_keywords"]

        r_parse = client.post(
            "/api/targets/parse",
            json={"raw_urls": "https://www.facebook.com/groups/testmilo\nhttps://www.facebook.com/MILOVietnam"},
        )
        assert r_parse.status_code == 200
        assert len(r_parse.json()["targets"]) == 2

        r_handoff = client.post("/api/scores/handoff-export")
        assert r_handoff.status_code == 200
        fname = r_handoff.json()["filename"]
        r_dl = client.get(f"/api/exports/{fname}")
        assert r_dl.status_code == 200

        with client.websocket_connect("/ws/logs") as ws:
            init_msg = ws.receive_json()
            assert init_msg["type"] == "init"
            assert "status" in init_msg["data"]
            assert "logs" in init_msg["data"]

