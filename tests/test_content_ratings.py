import sqlite3
import json
import sys
import tempfile
import time
import unittest
from contextlib import closing
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from content_ratings import ContentPolicy, age_band, cached_ratings, course_certification, enriched_rating, filter_summary
from audit_content_safety import audit
from feedback_rerank import FeedbackRerank
from services.recommendation import RecommendationService
from data_quality import profile


class ContentRatingTests(unittest.TestCase):
    def setUp(self):
        ids = ["adult", "restricted", "teen", "unrated"] + [f"safe-{i}" for i in range(24)]
        movies = pd.DataFrame({"movie_id": ids, "title": ids, "popularity": list(reversed(range(len(ids)))),
                               "content_rating": ["NC-17", "R", "PG-13", "Unknown"] + ["PG", "G"] * 12})
        self.users = pd.DataFrame({"user_id": [1], "age": [40]})
        self.dataset = SimpleNamespace(movies=movies, users=self.users)
        self.policy = ContentPolicy(movies, self.users)
        self.ranked = ids[:20]

    def test_age_boundaries_and_invalid_values(self):
        for age, band in [(0, "under_13"), (12, "under_13"), ("13", "13_to_17"), (16, "13_to_17"),
                          (17, "13_to_17"), (18, "adult"), (120, "adult"),
                          (None, "unknown"), (-1, "unknown"), (True, "unknown"), (13.5, "unknown"),
                          ("18.2", "unknown"), (121, "unknown"), (float("nan"), "unknown")]:
            with self.subTest(age=age):
                self.assertEqual(age_band(age), band)
                selected, removed = self.policy.select(self.ranked, band, 20)
                self.assertEqual(len(set(selected)), 20)
                if band == "adult":
                    self.assertEqual(selected, self.ranked)
                else:
                    self.assertFalse({"adult", "restricted", "unrated"} & set(selected))
                    self.assertEqual("teen" in selected, band == "13_to_17")
                    self.assertEqual(removed, 3 if band == "13_to_17" else 4)

    def test_shortage_reuses_allowed_then_returns_short_or_unavailable(self):
        pool = self.policy.defaults["unknown"]
        selected, _ = self.policy.select([], "unknown", 20, seen=set(pool))
        self.assertEqual(selected, list(pool[:20]))
        self.assertEqual(self.policy.select([], "unknown", 40)[0], list(pool))
        self.policy.defaults["unknown"] = ()
        with self.assertRaisesRegex(ValueError, "No eligible"):
            self.policy.finish({"recommendations": []}, "unknown", 20)

    def test_normal_cold_and_default_paths_check_the_final_response(self):
        service = RecommendationService(SimpleNamespace(user_index={}), self.dataset, None)
        service.settings = SimpleNamespace(storage_path="missing-content-test-db", recommendation_budget_seconds=0.5)
        unsafe = [{"movie_id": i, "title": i, "score": 1} for i in self.ranked]
        for method in ("ease", "llm_cold_start", "popularity"):
            result = {"method": method, "user_id": 1, "recommendations": unsafe}
            with patch.object(service, "_rank", return_value=result):
                served = service.recommend(1)
            self.assertEqual(served.content_filter["band"], "unknown")
            self.assertEqual(served.content_filter["removed"], 4)
            self.assertEqual(served.content_filter["backfilled"], 4)
            self.assertTrue(all(item.movie_id.startswith("safe-") for item in served.recommendations))
        with patch.object(service, "_rank", side_effect=AssertionError("deadline should skip ranking")):
            served = service.recommend(1, deadline=time.monotonic()-1)
        self.assertEqual(served.fallback_reason, "deadline")
        self.assertEqual(len(served.recommendations), 20)
        self.assertTrue(all(item.movie_id.startswith("safe-") for item in served.recommendations))

    def test_feedback_promotion_uses_only_age_allowed_scored_titles(self):
        service = RecommendationService(SimpleNamespace(user_index={}), self.dataset, None)
        service.feedback_rerank = FeedbackRerank({
            "source_model": "baseline", "movie_ids": ["safe-9", "safe-10"],
        })
        scores = {"safe-9": 1.0, "safe-10": 0.99, "safe-11": 0.90}
        ranked = [{"movie_id": i, "title": i, "score": scores.get(i, 0.5)} for i in self.ranked if i != "unrated"]
        ranked.insert(14, {"movie_id": "unrated", "title": "Unrated", "score": 1.0})
        result = {"method": "ease", "user_id": 1, "recommendations": ranked}
        expected = self.policy.finish(result, "unknown", 20)
        original = [item["movie_id"] for item in expected["recommendations"]]

        with patch.object(service, "_rank", return_value=result):
            served = service.recommend(1)
        actual = [item.movie_id for item in served.recommendations]
        self.assertEqual(served.feedback_promoted_from_rank, 12)
        self.assertEqual(served.content_filter, expected["content_filter"])
        self.assertEqual(actual[:9], original[:9])
        self.assertEqual((actual[9], actual[11]), (original[11], original[9]))
        self.assertEqual(set(actual), set(original))

        lower_scored = [{**item, "score": 0.89} if item["movie_id"] == "safe-11" else item for item in ranked]
        for method, recommendations in (
            ("ease", ranked[:15]),  # Eligible defaults may fill the slate but cannot be promoted.
            ("ease", lower_scored),
            ("popularity", ranked),
            ("llm_cold_start", ranked),
        ):
            with self.subTest(method=method), patch.object(service, "_rank", return_value={
                **result, "method": method, "recommendations": recommendations,
            }):
                self.assertIsNone(service.recommend(1).feedback_promoted_from_rank)

    def test_new_snapshot_overrides_adult_and_rejection_supersedes_last_good(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.db"
            with closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE metadata_snapshots (source_id,entity_type,entity_id,fetched_at,snapshot_id,record_json)")
                self.assertEqual(self.policy.serving_band(1, path), "adult")
                for stamp, raw, expected in [("a", '{"record":{"age":13}}', "13_to_17"),
                                             ("b", '{"record":{}}', "unknown")]:
                    db.execute("INSERT INTO metadata_snapshots VALUES ('cmu-metadata-api','user','1',?,1,?)", (stamp,raw))
                    db.commit()
                    self.assertEqual(self.policy.serving_band(1, path), expected)

    def test_certifications_use_us_release_and_reject_conflicts(self):
        def release(country, rating):
            return {"iso_3166_1": country, "release_dates": [{"certification": rating}]}
        foreign = release("GB", "PG")
        self.assertIsNone(course_certification({"rating": 9.8, "release_dates": {"results": [foreign]}}))
        self.assertEqual(course_certification({"release_dates": {"results": [foreign, release("US", "PG-13")]}}), "PG-13")
        self.assertEqual(course_certification({"mpaa_rating": "PG", "us_certification": "R"}), "Unknown")
        movie = next(row for row in cached_ratings().values() if row["content_rating"] == "PG")
        self.assertEqual(enriched_rating(movie["movie_id"], {"mpaa_rating": "R"}), "Unknown")
        self.assertEqual(enriched_rating(movie["movie_id"], {"imdb_id": "tt99999999999"}), "Unknown")
        self.assertIsNone(course_certification({"content_rating": "PG", "content_rating_source": "Wikidata:P1657"}))
        self.assertEqual(profile("movie_api", [{"mpaa_rating": "R"}])["features"]["content_rating"], {"R": 1})
        self.assertEqual(filter_summary([{"status": 200, "content_filter": {"considered": 20, "removed": 5,
                                                                          "backfilled": 5}}, {"status": 503}])["removed_share"], .25)

    def test_audit_cutoff_excludes_newer_responses_and_keeps_missing_ratings_separate(self):
        with tempfile.TemporaryDirectory() as directory, closing(sqlite3.connect(":memory:")) as db:
            folder = Path(directory)
            self.dataset.movies.to_csv(folder/"movies.csv.gz", index=False)
            pd.DataFrame({"user_id": [1], "age": [12]}).to_csv(folder/"users.csv.gz", index=False)
            db.execute("CREATE TABLE recommendation_requests (started_at,record_json)")
            db.execute("CREATE TABLE metadata_snapshots (source_id,entity_type,entity_id,fetched_at,snapshot_id,record_json)")
            for day, ids in [(1, ["restricted","unrated"]), (2, ["safe-0"])]:
                row = {"status": 200, "user_id": 1, "recommendations": [{"movie_id": i} for i in ids]}
                db.execute("INSERT INTO recommendation_requests VALUES (?,?)", (f"2026-12-0{day}T00:00:00+00:00",json.dumps(row)))
            sample = audit(db, folder, 20, datetime.fromisoformat("2026-12-02T00:00:00+00:00"))
            self.assertEqual(sample["sampled_rows"], 1)
            self.assertEqual(sample["bands"]["under_13"]["known_over_age_limit"], 1)
            self.assertEqual(sample["bands"]["under_13"]["unknown_rating_items"], 1)
