import sqlite3
import sys
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from audit_cold_start import audit, utc
from storage.metadata import COURSE_METADATA_SOURCE, MetadataStore
from storage.requests import RequestStore


def populate(path):
    start = utc("2026-12-10T12:00:00+00:00")
    with RequestStore(path) as store:
        for number, seconds, reason in (
            (0, -1, None), (1, 0, "live_profile_pending"),
            (2, 1, None), (3, 60, None),
        ):
            store.save_request({
                "request_id": str(number), "user_id": 42,
                "started_at": (start + timedelta(seconds=seconds)).isoformat(),
                "status": 200, "response_complete": True,
                "fallback_reason": reason, "serving_method": "popularity" if reason else "ease",
                "latency_ms": 400 if reason else 10,
                "versions": {"serving": "baseline"},
            })
    with MetadataStore(path) as store:
        for number, seconds, requested in ((0, -1, ["42"]), (1, 1, ["42", "43"]), (2, 60, ["42"])):
            stamp = start + timedelta(seconds=seconds)
            store.save_fetch({
                "fetch_id": str(number), "source_id": COURSE_METADATA_SOURCE, "entity_type": "user",
                "started_at": stamp, "finished_at": stamp + timedelta(seconds=2),
                "status": "failed", "requested_ids": requested, "missing_ids": requested,
                "http_status": 404, "error_type": "MissingMetadata",
            })
    return start


def test_counts_missing_ids_not_batches_and_uses_half_open_window(tmp_path):
    path = tmp_path / "events.sqlite3"
    start = populate(path)
    with closing(sqlite3.connect(path)) as db:
        result = audit(db, start, start + timedelta(minutes=1))
    assert result["counts"]["requests"] == 2
    assert result["counts"]["missing_user_ids"] == 2
    assert result["missing_user_lookups_per_1000_requests"] == 1000
    assert result["cold_start_fallback_share"] == 0.5
    assert result["latency_ms"]["p95"] == 400
    assert result["metadata_http_statuses"] == {"404": 1}
    assert result["preparation_admissions"] == {"unrecorded": 2}
    assert "user_id" not in result


def test_capped_tail_or_unreadable_data_cannot_report_complete_rates(tmp_path):
    path = tmp_path / "events.sqlite3"
    start = populate(path)
    with closing(sqlite3.connect(path)) as db:
        capped = audit(db, start, start + timedelta(minutes=1), request_limit=2)
        assert capped["missing_user_lookups_per_1000_requests"] is None
        assert capped["cold_start_fallback_share"] is None
        db.execute("UPDATE metadata_fetches SET record_json='invalid' WHERE fetch_id='1'")
        db.commit()
        invalid = audit(db, start, start + timedelta(minutes=1))
        assert invalid["coverage"]["metadata_fetches"]["unreadable"] == 1
        assert invalid["missing_user_lookups_per_1000_requests"] is None
        assert invalid["cold_start_fallback_share"] == 0.5
        with pytest.raises(ValueError):
            audit(db, start, start)


def test_post_audit_distinguishes_deferrals_from_no_preparation(tmp_path):
    path = tmp_path / "events.sqlite3"
    start = populate(path)
    with RequestStore(path) as store:
        store.connection.execute("""
            UPDATE recommendation_requests SET record_json=json_set(
                record_json, '$.preparation_admission',
                CASE WHEN request_id='1' THEN 'deferred_budget' ELSE NULL END)
        """)
        store.connection.commit()
        result = audit(store.connection, start, start + timedelta(minutes=1))
    assert result["preparation_admissions"] == {"deferred_budget": 1, "not_requested": 1}
    assert result["deferred_budget_share"] == 0.5
