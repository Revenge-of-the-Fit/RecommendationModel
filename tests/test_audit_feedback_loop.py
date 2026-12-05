import gzip
import json
import sqlite3
import sys
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from audit_feedback_loop import SOURCE, audit, freeze_cohort, utc
from services.versions import file_version
from storage.payloads import pack_json


def test_feedback_audit_stays_on_one_serving_version_and_checks_watch_coverage(tmp_path):
    start = utc("2026-11-01T12:00:00Z")
    end = start + timedelta(minutes=10)
    model_path = tmp_path / "recommender.npz"
    titles = [f"movie-{n:02}" for n in range(1, 21)]
    np.savez_compressed(model_path, movie_ids=titles[::-1], popularity=[0] * 9 + [1] * 11)
    model = file_version(model_path)
    cohort = freeze_cohort(model_path, model)
    assert cohort["movie_ids"] == titles[:2]

    for name, content in {
        "movies.csv.gz": "movie_id\n" + "\n".join(titles) + "\n",
        "events.csv.gz": "user_id,movie_id\n1,movie-01\n1,movie-01\n2,movie-20\n",
    }.items():
        with gzip.open(tmp_path / name, "wt", encoding="utf-8") as handle:
            handle.write(content)
    (tmp_path / "artifact-manifest.json").write_text(json.dumps({
        "model": {"sha256": model.removeprefix("sha256:")},
        "training": {"data_directory": str(tmp_path), "files": {
            name: file_version(tmp_path / name).removeprefix("sha256:")
            for name in ("events.csv.gz", "movies.csv.gz")
        }},
    }), encoding="utf-8")

    path = tmp_path / "telemetry.sqlite3"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE recommendation_requests (started_at TEXT, record_json TEXT);
            CREATE TABLE live_event_cursors (source_id TEXT, topic TEXT, partition INTEGER);
            CREATE TABLE kafka_events (
                source_id TEXT, topic TEXT, partition INTEGER, offset INTEGER, event_timestamp TEXT,
                event_type TEXT, parse_status TEXT, user_id INTEGER, movie_id TEXT,
                PRIMARY KEY (source_id, topic, partition, offset)
            ) WITHOUT ROWID;
        """)
        for offset, user, slate, version in (
            (-1, 1, titles, "before"), (0, 1, titles, "before"), (0, 1, titles, "before"),
            (1, 2, titles[::-1], "before"), (2, 1, titles, "after"), (10, 1, titles, "before"),
        ):
            stamp = start + timedelta(minutes=offset)
            record = {"user_id": user, "finished_at": (stamp + timedelta(seconds=1)).isoformat(),
                      "status": 200, "response_complete": True, "serving_method": "ease",
                      "feedback_promoted_from_rank": 11 if offset in (0, 2) else None,
                      "versions": {"model": model, "serving": version}, "recommendations": [
                          {"rank": rank, "movie_id": movie} for rank, movie in enumerate(slate, 1)
                      ]}
            db.execute("INSERT INTO recommendation_requests VALUES (?, ?)",
                       (stamp.isoformat(), pack_json(json.dumps(record))))
        for partition in (0, 1):
            db.execute("INSERT INTO live_event_cursors VALUES (?, ?, ?)", (*SOURCE, partition))
            for offset, seconds, kind, user, movie in (
                (0, -1, "rating", 1, titles[0]), (1, 1, "watch", 1, titles[1]),
                (2, 2, "watch", 1, titles[0]), (3, 120, "watch", 1, "elsewhere"),
                (4, 3601, "watch", 1, titles[1]), (5, 4200, "rating", 1, titles[0]),
            ):
                stamp = (start + timedelta(seconds=seconds)).isoformat()
                db.execute("INSERT INTO kafka_events VALUES (?, ?, ?, ?, ?, ?, 'parsed', ?, ?)",
                           (*SOURCE, partition, offset, stamp, kind, user, movie))
        db.commit()

        result = audit(path, model_path, model, "before", cohort, start, end, 100, 100)
        assert result["coverage"]["requests"]["duplicates"] == 1
        assert result["coverage"]["requests"]["other_ease_version"] == 1
        assert result["metrics"]["top_10_concentration"] == {"count": 2, "total": 20, "share": 0.1}
        assert result["metrics"]["subsequent_watch_pair_concentration"] == {"count": 1, "total": 2, "share": 0.5}
        assert result["metrics"]["one_hour_hit_rate_at_20"] == {"count": 1, "total": 2, "share": 0.5}
        assert result["metrics"]["rank_10_promotion_rate"] == {"count": 1, "total": 2, "share": 0.5}
        assert result["training_snapshot"]["training_pair_concentration"] == {"count": 1, "total": 2, "share": 0.5}

        db.execute("DELETE FROM kafka_events WHERE partition=1 AND offset=5")
        db.commit()
        partial = audit(path, model_path, model, "before", cohort, start, end, 100, 100)
        assert partial["coverage"]["follow_up_bracketed"] is False
        assert partial["metrics"]["one_hour_hit_rate_at_20"] == {"count": 1, "total": 2, "share": None}
