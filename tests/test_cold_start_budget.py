import sqlite3
import sys
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from services.metadata import MetadataBatch
from storage.database import open_database
from storage.live import LiveStore
from storage.requests import RequestStore
import test_live_users as fixtures


def admit_in_process(path, user):
    with LiveStore(path) as live:
        return live.admit_public(user, 4, 60, now=1000)


@pytest.fixture
def live_user():
    fixture = fixtures.LiveUserTests(methodName="runTest")
    fixture.setUp()
    try:
        yield fixture
    finally:
        fixture.tearDown()


def test_both_processes_share_budget_and_restart_cannot_reset_it(tmp_path):
    path = tmp_path / "events.sqlite3"
    with LiveStore(path):
        pass
    with ProcessPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(admit_in_process, [path] * 12, range(1, 13)))
    assert outcomes.count("admitted") == 4
    assert outcomes.count("deferred_budget") == 8
    with LiveStore(path) as live:
        assert live.admit_public(99, 4, 60, now=1059.999) == "deferred_budget"
        assert live.admit_public(99, 4, 60, now=999) == "deferred_budget"
        assert live.admit_public(99, 4, 60, now=1060) == "admitted"
        assert live.admit_public(99, 4, 60, now=1060) == "shared"
        assert live.connection.execute("SELECT admitted FROM cold_start_budget").fetchone()[0] == 1
        assert live.connection.execute("SELECT count(*) FROM live_users").fetchone()[0] == 5


def test_zero_budget_does_not_queue_requests_but_kafka_still_queues(tmp_path):
    path = tmp_path / "events.sqlite3"
    with RequestStore(path) as requests:
        requests.save_request({
            "request_id": "logged", "user_id": 42, "started_at": "2026-12-10T12:00:00+00:00",
        })
    with LiveStore(path) as live:
        assert live.admit_public(42, 0, 60, now=1000) == "deferred_budget"
        assert live.due_users(now=1000) == []
        live.enqueue(42, priority=0)
        assert [job["user_id"] for job in live.due_users(now=1000)] == [42]


def test_public_failure_needs_new_admission_but_kafka_retry_does_not(live_user):
    worker = live_user.worker(live_user.service().cold_start)
    with LiveStore(live_user.path) as live:
        live.admit_public(42, 1, 60, now=live_user.clock().timestamp())
    with patch.object(worker, "fetcher", return_value=MetadataBatch(404, error_type="MissingMetadata")) as fetch:
        worker.run_once(user_id=42)
        live_user.clock.advance(3)
        worker.run_once()
        assert fetch.call_count == 1
        with LiveStore(live_user.path) as live:
            assert live.admit_public(42, 1, 60, now=live_user.clock().timestamp()) == "deferred_budget"
        live_user.event(1, "GET /create_account")
        worker.run_once()
        assert fetch.call_count == 2


def test_unexpected_worker_failure_cannot_replay_a_public_admission(live_user):
    worker = live_user.worker(live_user.service().cold_start)
    with LiveStore(live_user.path) as live:
        live.admit_public(42, 4, 60, now=live_user.clock().timestamp())
    with patch("services.live_worker.MetadataCollector.collect", side_effect=RuntimeError("failed")):
        with pytest.raises(RuntimeError, match="failed"):
            worker.run_once(user_id=42)
    live_user.clock.advance(59)
    with LiveStore(live_user.path) as live:
        assert live.due_users(now=live_user.clock().timestamp()) == []
        assert live.admit_public(42, 4, 60, now=live_user.clock().timestamp()) == "cooldown"
        live_user.clock.advance(1)
        assert live.admit_public(42, 4, 60, now=live_user.clock().timestamp()) == "admitted"
    live_user.event(1, "GET /create_account")
    with live_user.sdk():
        worker.run_once()
    assert live_user.state()["prepared"] is not None


def test_recommendation_kafka_telemetry_cannot_bypass_public_budget(live_user):
    live_user.event(1, "recommendation request server:8082, status 200, result: a,b, 12 ms")
    assert live_user.queue() is None
    with LiveStore(live_user.path) as live:
        assert live.admit_public(42, 1, 60, now=live_user.clock().timestamp()) == "admitted"
    live_user.event(2, "recommendation request server:8082, status 200, result: a,b, 12 ms")
    assert live_user.queue()["event_backed"] == 0
    live_user.event(3, "GET /data/m/a/1.mpg")
    assert live_user.queue()["event_backed"] == 1


def test_legacy_migration_keeps_profiles_without_replaying_unattributed_work(tmp_path):
    path = tmp_path / "events.sqlite3"
    with closing(open_database(path)) as db:
        db.execute("DROP TABLE cold_start_budget")
        db.execute("ALTER TABLE live_users DROP COLUMN event_backed")
        db.execute("ALTER TABLE live_users DROP COLUMN request_pending")
        db.execute("INSERT INTO live_users(user_id, priority, record_json) VALUES (42, 2, '{\"profile\":null}')")
        db.execute("INSERT INTO live_users(user_id) VALUES (43)")
        db.execute("INSERT INTO live_users(user_id, priority) VALUES (44, 0), (45, 2)")
        db.execute("PRAGMA user_version=7")
        db.commit()
    with LiveStore(path) as live:
        assert [job["user_id"] for job in live.due_users(now=1000)] == [44, 45]
        with live.connection:
            live.connection.execute("DELETE FROM live_users WHERE user_id IN (44, 45)")
        assert live.due_users(now=1000) == []
        assert live.connection.execute(
            "SELECT record_json FROM live_users WHERE user_id=42",
        ).fetchone()[0] == '{"profile":null}'
        live.enqueue(42)
        assert live.admit_public(43, 4, 60, now=1000) == "admitted"
        assert [job["user_id"] for job in live.due_users(now=1000)] == [42, 43]
