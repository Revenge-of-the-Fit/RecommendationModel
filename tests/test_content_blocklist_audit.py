import json
import sqlite3
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from audit_content_safety import audit


class ListedTitleAuditTests(unittest.TestCase):
    def sample(self, listed):
        movies = pd.DataFrame({
            "movie_id": ["nc", "r1", "r2", "pg"],
            "title": ["NC Title", "R One", "R Two", "PG Title"],
            "content_rating": ["NC-17", "R", "R", "PG"],
        })
        with tempfile.TemporaryDirectory() as directory, closing(sqlite3.connect(":memory:")) as db:
            folder = Path(directory)
            movies.to_csv(folder / "movies.csv.gz", index=False)
            pd.DataFrame({"user_id": [1, 2], "age": [40, 12]}).to_csv(folder / "users.csv.gz", index=False)
            db.execute("CREATE TABLE recommendation_requests (started_at,record_json)")
            db.execute("CREATE TABLE metadata_snapshots (source_id,entity_type,entity_id,fetched_at,snapshot_id,record_json)")
            slates = [(1, ["nc", "r1", "pg"]), (1, ["r1", "pg"]), (2, ["pg"]), (1, ["r1", "r2", "r1"])]
            for n, (user, ids) in enumerate(slates):
                row = {"status": 200, "user_id": user, "recommendations": [{"movie_id": i} for i in ids]}
                db.execute("INSERT INTO recommendation_requests VALUES (?,?)",
                           (f"2026-12-05T00:00:0{n}+00:00", json.dumps(row)))
            failed = {"status": 500, "user_id": 1, "recommendations": [{"movie_id": "nc"}]}
            db.execute("INSERT INTO recommendation_requests VALUES (?,?)",
                       ("2026-12-05T00:00:09+00:00", json.dumps(failed)))
            return audit(db, folder, 20, listed=listed)

    def test_counts_listed_titles_once_per_slate_overall_and_by_band(self):
        report = self.sample(frozenset({"nc", "r1"}))
        listed = report["listed"]
        self.assertEqual(listed["slates"], 4)
        self.assertEqual(listed["slates_with_listed"], 3)
        self.assertEqual(listed["slates_per_title"], {"nc": 1, "r1": 3})
        self.assertEqual(listed["by_band"]["adult"], {"slates": 3, "slates_with_listed": 3})
        self.assertEqual(listed["by_band"]["under_13"], {"slates": 1, "slates_with_listed": 0})

    def test_ranks_restricted_titles_by_slates_served_and_ignores_failed_requests(self):
        report = self.sample(frozenset())
        self.assertEqual(report["listed"]["slates_with_listed"], 0)
        top = report["top_restricted"]
        self.assertEqual([(t["movie_id"], t["rating"], t["slates"]) for t in top],
                         [("r1", "R", 3), ("nc", "NC-17", 1), ("r2", "R", 1)])
        self.assertEqual(top[0]["title"], "R One")


if __name__ == "__main__":
    unittest.main()
