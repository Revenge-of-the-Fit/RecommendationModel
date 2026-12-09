import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from audit_fairness import audit, utc
from storage.metadata import COURSE_METADATA_SOURCE, MetadataStore
from storage.requests import RequestStore


def test_fairness_audit_uses_first_request_and_ignores_future_age(tmp_path):
    path = tmp_path / "events.sqlite3"
    start = utc("2026-12-08T16:00:00+00:00")
    minute = timedelta(minutes=1)
    slate = [{"rank": rank, "movie_id": str(rank)} for rank in range(1, 21)]
    with RequestStore(path) as store:
        for request_id, user, stamp, eligibility in (
            ("before", 1, start - minute, "eligible"),
            ("later_request_written_first", 2, start + 2 * minute, "eligible"),
            ("first_request_written_later", 2, start + minute, "unknown"),
            ("another_user", 3, start + minute, "eligible"),
            ("after", 1, start + 10 * minute, "eligible"),
        ):
            store.save_request({
                "request_id": request_id, "user_id": user, "started_at": stamp.isoformat(),
                "personalization_eligibility": eligibility, "status": 200, "serving_method": "ease",
                "recommendations": slate, "content_filter": {"backfilled": 0},
            })
    with MetadataStore(path) as store:
        for user, stamp in ((2, start + 2 * minute), (3, start - minute)):
            fetch = str(user)
            store.save_fetch({
                "fetch_id": fetch, "source_id": COURSE_METADATA_SOURCE, "entity_type": "user",
                "requested_ids": [user], "started_at": stamp, "finished_at": stamp, "status": "success",
            }, [{
                "snapshot_id": fetch, "source_id": COURSE_METADATA_SOURCE, "entity_id": user,
                "entity_type": "user", "fetched_at": stamp, "record": {"age": 30},
            }])
        result = audit(store.connection, start, start + 10 * minute, limit=20)
    assert result["retained_window_bracketed"]
    assert result["first_requests"] == 2
    assert result["valid_as_of_age"] == 1
    assert result["eligibility_coverage"] == 0.5
    assert result["observed_gap"] is None
