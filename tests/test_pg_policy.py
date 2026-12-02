import csv
import gzip
import os
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from download_data import DATA_DIRECTORY, FILE_HASHES, DatasetDownloader
from services.metadata import MetadataBatch, MetadataCollector, MetadataRateLimiter
from services.pg_policy import CuratedPG, PG_LIST, adult
from storage.metadata import COURSE_METADATA_SOURCE, MetadataStore


def test_every_allowlisted_movie_exists_in_pinned_course_catalog():
    path = Path(os.environ.get("PG_TEST_CATALOG", DATA_DIRECTORY / "movies.csv.gz"))
    if not path.exists() and "PG_TEST_CATALOG" not in os.environ and not os.environ.get("GITHUB_ACTIONS"):
        pytest.skip("Set PG_TEST_CATALOG or download the course catalog to run this integration check")
    assert DatasetDownloader.get_checksum(path) == FILE_HASHES["movies.csv.gz"]
    with gzip.open(path, "rt", encoding="utf-8", newline="") as source:
        movies = pd.DataFrame(csv.DictReader(source))
    policy = CuratedPG(SimpleNamespace(movies=movies, users=pd.DataFrame()))
    assert len({movie.movie_id for movie in policy.pool}) == 50
    with PG_LIST.open(encoding="utf-8") as source:
        assert all(row["studio_source"].startswith("https://") for row in csv.DictReader(source))


@pytest.mark.parametrize("age,allowed", [
    (17, False), (18, True), ("18", True), (18.0, True), (120, True), (121, False),
    (None, False), ("", False), ("adult", False), (True, False), (-1, False),
    (17.9, False), (18.5, False), (float("nan"), False), (float("inf"), False),
])
def test_age_boundary_and_invalid_inputs(age, allowed):
    assert adult(age) is allowed


def test_live_age_overrides_catalog_and_invalid_refresh_revokes_adult(tmp_path):
    movies = pd.read_csv(PG_LIST).assign(title="Test movie")
    users = pd.DataFrame({"user_id": [42], "age": ["30"]})
    policy = CuratedPG(SimpleNamespace(movies=movies, users=users))
    db = tmp_path / "requests.sqlite3"
    with MetadataStore(db) as store:
        record = {"user_id": 42}
        def fetch(kind, ids):
            return MetadataBatch(200, records={"42": dict(record)}, response={"body": dict(record)})
        collector = MetadataCollector(store, COURSE_METADATA_SOURCE, fetch, limiter=MetadataRateLimiter(0))
        assert policy.allows_normal_ranking(42, db)
        for age, allowed in [(17, False), (18, True), ("invalid", False), (19, True), (None, False)]:
            record["age"] = age
            collector.collect("user", [42], force=True)
            assert policy.allows_normal_ranking(42, db) is allowed
        del record["age"]
        collector.collect("user", [42], force=True)
        assert not policy.allows_normal_ranking(42, db)
    assert not policy.allows_normal_ranking(42, tmp_path / "unavailable.sqlite3")
    assert not (tmp_path / "unavailable.sqlite3").exists()
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE metadata_snapshots SET record_json='broken'")
    assert not policy.allows_normal_ranking(42, db)


def test_startup_rejects_incomplete_catalog():
    movies = pd.read_csv(PG_LIST).iloc[:-1].assign(title="Test movie")
    with pytest.raises(ValueError, match="50 distinct PG films"):
        CuratedPG(SimpleNamespace(movies=movies, users=pd.DataFrame()))
