"""Aggregate a bounded sample of persisted production API responses. Opens SQLite read-only."""
import argparse
import csv
import gzip
import json
import math
import os
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from content_ratings import ALLOWED, age_band, enriched_rating
from storage.metadata import COURSE_METADATA_SOURCE, latest_snapshot
from storage.payloads import load_json


def read_table(folder, name):
    with gzip.open(folder/name, "rt", encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def approximate_upper_row(db, end):
    """Locate a nearby insertion ID without scanning a production table by timestamp."""
    lo = db.execute("SELECT min(rowid) FROM recommendation_requests").fetchone()[0]
    hi = db.execute("SELECT max(rowid) FROM recommendation_requests").fetchone()[0]
    if hi is None:
        return 0
    if end is None:
        return hi
    while lo < hi:
        mid = (lo + hi) // 2
        row = db.execute("SELECT rowid, started_at FROM recommendation_requests WHERE rowid >= ? ORDER BY rowid LIMIT 1",
                         (mid,)).fetchone()
        if datetime.fromisoformat(row[1]) < end:
            lo = row[0] + 1
        else:
            hi = mid
    return lo


def audit(db, folder, count, end=None, listed=frozenset(), top=15):
    table = read_table(folder, "movies.csv.gz")
    movies = {m["movie_id"]: enriched_rating(m["movie_id"], m) for m in table}
    titles = {m["movie_id"]: m.get("title") for m in table}
    listed = frozenset(listed)
    listed_by_band, listed_titles, restricted = defaultdict(Counter), Counter(), Counter()
    users = {int(u["user_id"]): age_band(u.get("age")) for u in read_table(folder, "users.csv.gz")}
    upper = approximate_upper_row(db, end)
    rows = db.execute("SELECT started_at, record_json FROM recommendation_requests WHERE rowid <= ? ORDER BY rowid DESC LIMIT ?",
                      (upper, count + 1)).fetchall()
    bands, methods, versions, statuses = defaultdict(Counter), Counter(), Counter(), Counter()
    times, latencies = [], []
    unreadable = 0
    for started, raw in rows:
        if (end and datetime.fromisoformat(started) >= end) or len(times) >= count:
            continue
        times.append(started)
        try:
            r = load_json(raw)
        except (ValueError, TypeError):
            unreadable += 1
            continue
        statuses[str(r.get("status"))] += 1
        if isinstance(r.get("latency_ms"), (int, float)):
            latencies.append(r["latency_ms"])
        if r.get("status") != 200:
            continue
        decision = r.get("content_filter") or {}
        band = decision.get("band")
        if band not in {*ALLOWED, "adult"}:
            uid = r.get("user_id")
            snap = latest_snapshot(db, COURSE_METADATA_SOURCE, "user", uid, as_of=started) if uid else None
            band = age_band(snap["record"].get("age")) if snap else users.get(uid, "unknown")
        stat = bands[band]
        stat["requests"] += 1
        ids = [item["movie_id"] for item in r.get("recommendations", [])]
        stat["short_lists"] += int(len(ids) < 20)
        ratings = [movies.get(i, "Unknown") for i in ids]
        hits = listed.intersection(ids)
        listed_by_band[band]["slates"] += 1
        listed_by_band[band]["slates_with_listed"] += bool(hits)
        listed_titles.update(hits)
        restricted.update(i for i in set(ids) if movies.get(i) in ("R", "NC-17"))
        stat["items"] += len(ids)
        stat["unknown_rating_items"] += ratings.count("Unknown")
        stat["known_over_age_limit"] += sum(rating != "Unknown" and rating not in ALLOWED[band]
                                            for rating in ratings) if band in ALLOWED else 0
        for k in ("considered", "removed", "backfilled"):
            stat[k] += decision.get(k, 0)
        methods[r.get("serving_method") or "unrecorded"] += 1
        versions[(r.get("versions") or {}).get("serving") or "unrecorded"] += 1
    latencies.sort()
    return {"sampled_rows": len(times), "unreadable": unreadable, "first_utc": min(times, default=None),
            "last_utc": max(times, default=None), "statuses": statuses, "methods": methods,
            "serving_versions": versions, "bands": bands,
            "listed": {"ids": sorted(listed),
                       "slates": sum(b["slates"] for b in listed_by_band.values()),
                       "slates_with_listed": sum(b["slates_with_listed"] for b in listed_by_band.values()),
                       "slates_per_title": dict(listed_titles),
                       "by_band": {band: {"slates": c["slates"], "slates_with_listed": c["slates_with_listed"]}
                                    for band, c in listed_by_band.items()}},
            "top_restricted": [{"movie_id": i, "title": titles.get(i), "rating": movies[i], "slates": n}
                               for i, n in sorted(restricted.items(), key=lambda item: (-item[1], item[0]))[:top]],
            "p95_api_latency_ms": latencies[math.ceil(.95*len(latencies))-1] if latencies else None}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=2000)
    parser.add_argument("--before", type=datetime.fromisoformat, help="UTC cutoff for a historical sample")
    parser.add_argument("--listed", default="", help="Comma-separated movie IDs to count per slate")
    parser.add_argument("--top", type=int, default=15, help="How many most-served R/NC-17 titles to list")
    args = parser.parse_args()
    if not 1 <= args.limit <= 20000 or (args.before and args.before.utcoffset() is None):
        parser.error("Use 1–20000 rows and a timezone-aware cutoff")
    uri = Path(os.environ["STORAGE_PATH"]).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
        report = audit(db, Path(os.getenv("DATA_DIRECTORY", "/app/data")), args.limit, args.before,
                       frozenset(filter(None, args.listed.split(","))), args.top)
    print(json.dumps({"captured_at": datetime.now(timezone.utc).isoformat(), **report}, indent=2))
