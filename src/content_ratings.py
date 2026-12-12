"""US movie certifications and the serving-time policy. No network access."""
import csv
import sqlite3
import math
from contextlib import closing
from functools import lru_cache
from pathlib import Path

RATINGS = ("G", "PG", "PG-13", "R", "NC-17")
SNAPSHOT = Path(__file__).with_name("us_content_ratings.csv")
BLOCKLIST = Path(__file__).with_name("content_blocklist.csv")
ALLOWED = {"unknown": frozenset(RATINGS[:2]), "under_13": frozenset(RATINGS[:2]),
           "13_to_17": frozenset(RATINGS[:3])}


@lru_cache(maxsize=1)
def blocked_ids():
    """Frozen movie IDs withheld from every age band, including adults."""
    with BLOCKLIST.open(encoding="utf-8", newline="") as stream:
        ids = [row["movie_id"] for row in csv.DictReader(stream)]
    if len(set(ids)) != len(ids) or not all(ids):
        raise ValueError("Invalid content blocklist")
    return frozenset(ids)


def course_certification(record):
    """Only explicit US/MPA fields qualify. Numeric audience scores are unrelated."""
    values = [record[k] for k in ("us_certification", "mpaa_rating") if record.get(k)]
    if record.get("content_rating") and not record.get("content_rating_source"):
        values.append(record["content_rating"])
    if record.get("iso_3166_1") == "US" and record.get("certification"):
        values.append(record["certification"])
    releases = record.get("release_dates")
    if isinstance(releases, dict):
        for country in releases.get("results") or []:
            if isinstance(country, dict) and country.get("iso_3166_1") == "US":
                values.extend(entry["certification"] for entry in country.get("release_dates") or []
                              if isinstance(entry, dict) and entry.get("certification"))
    if not values:
        return None
    normalized = {str(v).strip().upper() for v in values}
    return next(iter(normalized)) if len(normalized) == 1 and normalized <= set(RATINGS) else "Unknown"


@lru_cache(maxsize=1)
def cached_ratings():
    with SNAPSHOT.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    cache = {r["movie_id"]: r for r in rows}
    if len(cache) != len(rows) or any(r["content_rating"] not in (*RATINGS, "Unknown") for r in rows):
        raise ValueError("Invalid US certification snapshot")
    return cache


def enriched_rating(movie_id, record):
    """Resolve one course row without inferring a classification from genre or title."""
    cached = cached_ratings().get(movie_id)
    if cached and record.get("imdb_id") and cached["imdb_id"] != record["imdb_id"]:
        cached = None
    course = course_certification(record)
    if course is not None:
        if cached and cached["content_rating"] != course:
            # An empty Wikidata match can be filled by the course. A known disagreement
            # or an ambiguous matched edition stays unresolved until the next review.
            if cached["content_rating"] != "Unknown" or cached["source"] != "Wikidata:P1657:":
                return "Unknown"
        return course
    return cached["content_rating"] if cached else "Unknown"


def age_band(value):
    if isinstance(value, str):
        digits = value.strip()
        if not (digits.isascii() and digits.isdecimal() and len(digits) <= 3):
            return "unknown"
        value = int(digits)
    if type(value) not in (float, int) or not 0 <= value <= 120 or int(value) != value:
        return "unknown"
    if value < 13:
        return "under_13"
    return "13_to_17" if value < 18 else "adult"


class ContentPolicy:
    def __init__(self, movies, users, blocked=None):
        self.blocked = blocked_ids() if blocked is None else frozenset(blocked)
        self.ratings = {r["movie_id"]: r.get("content_rating", "Unknown") for r in movies.to_dict("records")}
        self.titles = dict(zip(movies.movie_id, movies.title))
        self.bands = dict(zip(users.user_id, users.age.map(age_band))) if "age" in users else {}
        scores = {}
        if "popularity" in movies:
            for movie_id, popularity in zip(movies.movie_id, movies.popularity):
                try:
                    score = float(popularity)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(score):
                    scores[movie_id] = score
        order = sorted(self.ratings, key=lambda i: (-scores.get(i, 0), i))
        self.defaults = {band: tuple(i for i in order if self.ratings[i] in allowed and i not in self.blocked)
                         for band, allowed in ALLOWED.items()}
        self.defaults["adult"] = tuple(i for i in order if i not in self.blocked)

    def serving_band(self, user_id, storage_path):
        from storage.metadata import COURSE_METADATA_SOURCE, latest_snapshot
        try:
            uri = Path(storage_path).resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=0.01)) as db:
                snapshot = latest_snapshot(db, COURSE_METADATA_SOURCE, "user", user_id)
            if snapshot is not None:
                record = snapshot.get("record")
                return age_band(record.get("age") if isinstance(record, dict) else None)
        except (sqlite3.Error, OSError, ValueError, TypeError):
            return "unknown"
        return self.bands.get(user_id, "unknown")

    def select(self, ids, band, limit, seen=()):
        ranked = list(dict.fromkeys(ids))[:limit]
        if band == "adult" and ranked and self.blocked.isdisjoint(ranked):
            return ranked, 0
        if band not in self.defaults:
            band = "unknown"
        allowed = ALLOWED.get(band)
        kept = [i for i in ranked if i not in self.blocked and (allowed is None or self.ratings.get(i) in allowed)]
        removed = len(ranked) - len(kept)
        if len(kept) < limit:
            taken = set(kept)
            for movie_id in self.defaults[band]:
                if movie_id not in taken and movie_id not in seen:
                    kept.append(movie_id)
                    taken.add(movie_id)
                    if len(kept) == limit:
                        break
            if not ranked and len(kept) < limit:
                # Only an otherwise incomplete default slate may re-offer a previously seen title.
                kept.extend(i for i in self.defaults[band] if i not in taken)
                kept = kept[:limit]
        return kept, removed

    def finish(self, result, band, limit, seen=()):
        original = {r["movie_id"]: r for r in result["recommendations"]}
        ids, removed = self.select(original, band, limit, seen)
        if not ids:
            raise ValueError("No eligible movies available under the US content policy")
        items = [original[i] if i in original else {"movie_id": i, "title": self.titles[i],
                 "score": 0.0, "reason": "Eligible catalog popularity fallback"} for i in ids]
        return {**result, "recommendations": items, "content_filter": {
            "band": band, "considered": len(original), "removed": removed,
            "backfilled": sum(i not in original for i in ids),
        }}


def filter_summary(records):
    decisions = [row["content_filter"] for row in records if row.get("status") == 200
                 and isinstance(row.get("content_filter"), dict)]
    considered = sum(d["considered"] for d in decisions)
    removed = sum(d["removed"] for d in decisions)
    return {"requests": len(decisions), "considered": considered, "removed": removed,
            "backfilled": sum(d["backfilled"] for d in decisions),
            "removed_share": removed / considered if considered else None}
