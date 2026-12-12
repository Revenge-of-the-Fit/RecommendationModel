import sys
import unittest
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from content_ratings import ContentPolicy, blocked_ids, cached_ratings

NC17_IN_SNAPSHOT = {
    "bad+education+2004", "crash+1996", "in+the+realm+of+the+senses+1976", "kids+1995",
    "orgazmo+1997", "paris_+france+1994", "showgirls+1995",
    "the+cook_+the+thief_+his+wife++her+lover+1989", "the+evil+dead+1981",
}


class BlocklistPolicyTests(unittest.TestCase):
    def setUp(self):
        ids = ["nc", "r1"] + [f"g-{i}" for i in range(30)]
        movies = pd.DataFrame({
            "movie_id": ids, "title": ids, "popularity": list(reversed(range(len(ids)))),
            "content_rating": ["NC-17", "R"] + ["PG"] * 30,
        })
        users = pd.DataFrame({"user_id": [1], "age": [40]})
        self.policy = ContentPolicy(movies, users, blocked={"nc"})

    def test_adult_slates_drop_a_blocked_title_and_stay_full(self):
        ranked = ["nc", "r1"] + [f"g-{i}" for i in range(18)]
        kept, removed = self.policy.select(ranked, "adult", 20)
        self.assertNotIn("nc", kept)
        self.assertEqual(removed, 1)
        self.assertEqual(len(kept), 20)
        self.assertEqual(kept[:19], ranked[1:])
        self.assertEqual(len(set(kept)), 20)

    def test_adult_slates_without_blocked_titles_are_unchanged(self):
        ranked = ["r1"] + [f"g-{i}" for i in range(19)]
        self.assertEqual(self.policy.select(ranked, "adult", 20), (ranked, 0))

    def test_defaults_never_offer_a_blocked_title(self):
        for band in ("adult", "under_13", "13_to_17", "unknown"):
            kept, _ = self.policy.select([], band, 20)
            self.assertNotIn("nc", kept, band)
            self.assertEqual(len(kept), 20, band)

    def test_minor_slates_still_follow_their_rating_limits(self):
        kept, removed = self.policy.select(["nc", "r1", "g-0"], "under_13", 3)
        self.assertEqual(removed, 2)
        self.assertTrue(all(i.startswith("g-") for i in kept))

    def test_finish_reports_blocked_titles_as_removed_and_backfilled(self):
        recommendations = [{"movie_id": "nc", "title": "nc", "score": 1.0}] + [
            {"movie_id": f"g-{i}", "title": f"g-{i}", "score": 0.5} for i in range(19)]
        served = self.policy.finish({"recommendations": recommendations}, "adult", 20)
        self.assertEqual(len(served["recommendations"]), 20)
        self.assertEqual(served["content_filter"]["band"], "adult")
        self.assertEqual(served["content_filter"]["removed"], 1)
        self.assertEqual(served["content_filter"]["backfilled"], 1)
        self.assertNotIn("nc", [item["movie_id"] for item in served["recommendations"]])


class FrozenBlocklistTests(unittest.TestCase):
    def test_the_frozen_list_is_exactly_the_snapshots_nc17_titles(self):
        self.assertEqual(blocked_ids(), NC17_IN_SNAPSHOT)
        for movie_id in blocked_ids():
            self.assertEqual(cached_ratings()[movie_id]["content_rating"], "NC-17", movie_id)

    def test_every_nc17_title_in_the_snapshot_is_listed(self):
        snapshot = {i for i, row in cached_ratings().items() if row["content_rating"] == "NC-17"}
        self.assertEqual(blocked_ids(), snapshot)


if __name__ == "__main__":
    unittest.main()
