"""Temporary US-PG serving policy for the content-safety incident."""

import csv
import random
import sqlite3
from contextlib import closing
from pathlib import Path

from models.serving import Recommendation, RecommendationResult
from services.versions import file_version
from storage.metadata import COURSE_METADATA_SOURCE, latest_snapshot


PG_LIST = Path(__file__).with_name("curated_pg.csv")


def adult(age) -> bool:
    if isinstance(age, str):
        age = age.strip()
        if not (age.isascii() and age.isdecimal() and len(age) <= 3):
            return False
        age = int(age)
    return type(age) in (int, float) and 18 <= age <= 120 and int(age) == age


class CuratedPG:
    def __init__(self, dataset):
        titles = dict(zip(dataset.movies["movie_id"], dataset.movies["title"]))
        with PG_LIST.open(encoding="utf-8", newline="") as source:
            rows = list(csv.DictReader(source))
        ids = [row["movie_id"] for row in rows]
        if (len(ids) != 50 or len(set(ids)) != 50 or not set(ids) <= titles.keys()
                or any(row["us_rating"] != "PG" for row in rows)):
            raise ValueError("The PG list must contain 50 distinct PG films in the serving catalog")
        self.pool = tuple(Recommendation(movie_id=i, title=titles[i], score=0) for i in ids)
        self.version = file_version(PG_LIST)
        users = dataset.users
        self.catalog_adults = set(users.loc[users["age"].map(adult), "user_id"]) if "age" in users else set()

    def allows_normal_ranking(self, user_id, storage_path):
        # The SQLite writer and Kafka can be offline. This lookup takes no writer lock.
        try:
            uri = Path(storage_path).resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=0.01)) as db:
                snapshot = latest_snapshot(db, COURSE_METADATA_SOURCE, "user", user_id)
            if snapshot is None:
                return user_id in self.catalog_adults
            record = snapshot.get("record")
            return isinstance(record, dict) and adult(record.get("age"))
        except (sqlite3.Error, OSError, TypeError, ValueError):
            return False

    def recommend(self, user_id):
        return RecommendationResult(
            user_id=user_id, method="curated_pg",
            recommendations=random.Random(user_id).sample(self.pool, 20),
        )
