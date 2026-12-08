"""Measure adult personalization audit coverage from retained API logs."""
import argparse
import json
import math
import os
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from content_ratings import age_band
from storage.metadata import COURSE_METADATA_SOURCE, MetadataStore, latest_snapshot
from storage.payloads import load_json


AGE_GROUPS = ("18_to_39", "40_to_120")
MAX_GAP = 0.05
MIN_COVERAGE = 0.90
MIN_ELIGIBLE = 100
MIN_PUBLISHED_CELL = 10


def utc(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Use a timestamp with a timezone")
    return stamp.astimezone(timezone.utc)


def age_group(db, user, stamp):
    try:
        snapshot = latest_snapshot(db, COURSE_METADATA_SOURCE, "user", user, as_of=stamp)
        if not MetadataStore.is_fresh(snapshot, 86400, now=stamp):
            return "missing_or_stale_age"
        age = snapshot["record"].get("age")
        band = age_band(age)
    except (AttributeError, KeyError, TypeError, ValueError):
        return "invalid_age"
    if band == "unknown":
        return "invalid_age"
    if band != "adult":
        return "minor"
    return AGE_GROUPS[int(int(age) >= 40)]


def personalized_slate(record):
    """A failed response is a known non-delivery; incomplete telemetry is unknown."""
    if not isinstance(record.get("status"), int):
        return None
    if record["status"] != 200:
        return False
    method = record.get("serving_method")
    if method == "popularity":
        return False
    if method not in ("ease", "llm_cold_start"):
        return None
    items = record.get("recommendations")
    if not isinstance(items, list) or not all(
        isinstance(item, dict) and item.get("rank") == rank
        and isinstance(item.get("movie_id"), str) and item["movie_id"]
        for rank, item in enumerate(items, 1)
    ) or len({item["movie_id"] for item in items}) != len(items):
        return None
    if len(items) != 20:
        return False
    filtering = record.get("content_filter") or {}
    backfilled = filtering.get("backfilled")
    return backfilled == 0 if type(backfilled) is int and 0 <= backfilled <= 20 else None


def audit(db, start, end, *, limit, serving_version=None):
    # The request table has no global timestamp index. Bound the rowid tail, then
    # sort the window by timestamp so async persistence order cannot choose a user.
    rows = db.execute("""
        WITH tail AS (
            SELECT rowid, started_at, user_id FROM recommendation_requests
            ORDER BY rowid DESC LIMIT ?
        )
        SELECT started_at, user_id, rowid, CASE WHEN started_at >= ? AND started_at < ?
            THEN (SELECT record_json FROM recommendation_requests WHERE rowid = tail.rowid) END
        FROM tail ORDER BY started_at, rowid
    """, (limit + 1, start.isoformat(), end.isoformat()))
    counts = Counter(dict.fromkeys((
        "rows_read", "window_rows", "unreadable", "other_version_rows", "no_user_id",
        "eligible", "ineligible", "unknown", "unrecorded", "usable_outcome",
    ), 0))
    methods = defaultdict(Counter)
    cohorts = defaultdict(Counter)
    first_users, latencies = set(), []
    oldest, newest = None, None
    for started, user, _, payload in rows:
        oldest = oldest or started
        newest = started
        counts["rows_read"] += 1
        if payload is None:
            continue
        counts["window_rows"] += 1
        try:
            record = load_json(payload)
            if not isinstance(record, dict):
                raise ValueError("Invalid request record")
        except (TypeError, ValueError):
            counts["unreadable"] += 1
            continue
        if serving_version and (record.get("versions") or {}).get("serving") != serving_version:
            counts["other_version_rows"] += 1
            continue
        if type(user) is not int or user <= 0:
            counts["no_user_id"] += 1
            continue
        latency = record.get("latency_ms")
        if type(latency) in (int, float) and math.isfinite(latency) and latency >= 0:
            latencies.append(latency)
        if user in first_users:
            continue
        first_users.add(user)
        status = record.get("personalization_eligibility")
        status = status if status in ("eligible", "ineligible", "unknown") else "unrecorded"
        counts[status] += 1
        group = age_group(db, user, started)
        valid_age = group in (*AGE_GROUPS, "minor")
        cohort = cohorts[group]
        cohort["users"] += 1
        cohort[status] += 1
        method = record.get("serving_method")
        by_method = methods[method if method in ("ease", "llm_cold_start", "popularity") else "unrecorded"]
        by_method["first_requests"] += 1
        by_method["valid_as_of_age"] += int(valid_age)
        outcome = personalized_slate(record)
        counts["usable_outcome"] += int(outcome is not None)
        if status == "eligible":
            cohort["eligible_outcome_known"] += int(outcome is not None)
            cohort["personalized_top20"] += int(outcome is True)

    age_valid = sum(cohorts[group]["users"] for group in (*AGE_GROUPS, "minor"))
    eligible_with_age = sum(cohorts[group]["eligible"] for group in (*AGE_GROUPS, "minor"))
    users = len(first_users)
    eligibility_coverage = (counts["eligible"] + counts["ineligible"]) / users if users else None
    eligible_age_coverage = eligible_with_age / counts["eligible"] if counts["eligible"] else None
    bracketed = bool(oldest and utc(oldest) <= start and utc(newest) >= end)
    releasable = all(cohorts[group]["users"] >= MIN_PUBLISHED_CELL for group in AGE_GROUPS)
    eligible_rates = {}
    if (bracketed and not counts["unreadable"] and releasable and eligibility_coverage >= MIN_COVERAGE
            and eligible_age_coverage is not None and eligible_age_coverage >= MIN_COVERAGE):
        for group in AGE_GROUPS:
            c = cohorts[group]
            if c["eligible"] >= MIN_ELIGIBLE and c["eligible_outcome_known"] == c["eligible"]:
                eligible_rates[group] = c["personalized_top20"] / c["eligible"]
    gap = abs(eligible_rates[AGE_GROUPS[0]] - eligible_rates[AGE_GROUPS[1]]) if len(eligible_rates) == 2 else None
    latencies.sort()
    return {
        "window_start_utc": start.isoformat(), "window_end_utc": end.isoformat(),
        "selected_serving_version": serving_version, "retained_window_bracketed": bracketed,
        "row_limit": limit, "counts": dict(counts), "first_requests": users, "methods": dict(methods),
        "valid_as_of_age": age_valid, "age_coverage": age_valid / users if users else None,
        "eligibility_coverage": eligibility_coverage, "eligible_as_of_age_coverage": eligible_age_coverage,
        "age_and_eligibility": {
            group: dict(stats) if stats["users"] >= MIN_PUBLISHED_CELL else {"users": f"<{MIN_PUBLISHED_CELL}"}
            for group, stats in sorted(cohorts.items())
        },
        "p95_api_latency_ms": latencies[math.ceil(0.95 * len(latencies)) - 1] if latencies else None,
        "api_latency_rows": len(latencies), "observed_personalized_top20_rates": eligible_rates if gap is not None else {},
        "observed_gap": gap, "gap_at_most_5_points": gap <= MAX_GAP if gap is not None else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=utc, required=True)
    parser.add_argument("--end", type=utc, required=True)
    parser.add_argument("--limit", type=int, default=40000)
    parser.add_argument("--serving-version")
    parser.add_argument("--storage-path", type=Path,
                        default=Path(os.getenv("STORAGE_PATH", "/app/state/events/events.sqlite3")))
    args = parser.parse_args()
    if not 0 < (args.end - args.start).total_seconds() <= 3600 or not 1 <= args.limit <= 100000:
        parser.error("Use a window up to one hour and a row limit of 1–100000")
    with closing(sqlite3.connect(args.storage_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        output = audit(db, args.start, args.end, limit=args.limit, serving_version=args.serving_version)
    print(json.dumps(output, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
