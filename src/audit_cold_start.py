"""Summarize cold-start pressure from bounded, read-only production telemetry."""

import argparse
import json
import math
import os
import sqlite3
import time
from collections import Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from storage.metadata import COURSE_METADATA_SOURCE
from storage.payloads import load_json


COLD_FALLBACKS = {
    "live_profile_pending", "cold_start_profile_unavailable",
    "no_description_or_positive_history",
}


def utc(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Timestamps must include a timezone")
    return stamp.astimezone(timezone.utc)


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[math.ceil(fraction * len(ordered)) - 1] if ordered else None


def window_records(db, table, start, end, limit, coverage):
    if table not in ("recommendation_requests", "metadata_fetches"):
        raise ValueError("Unsupported audit table")
    oldest = newest = None
    counts = Counter(rows_read=0, window_rows=0, unreadable=0, invalid_timestamps=0)
    rows = db.execute(f"""
        WITH tail AS MATERIALIZED (
            SELECT rowid, started_at FROM {table} ORDER BY rowid DESC LIMIT ?
        )
        SELECT started_at, CASE WHEN started_at >= ? AND started_at < ? THEN
            (SELECT record_json FROM {table} WHERE rowid=tail.rowid) END
        FROM tail
    """, (limit, start.isoformat(), end.isoformat()))
    for raw_stamp, payload in rows:
        counts["rows_read"] += 1
        try:
            stamp = utc(raw_stamp)
        except (TypeError, ValueError):
            counts["invalid_timestamps"] += 1
            continue
        oldest = min(oldest, stamp) if oldest else stamp
        newest = max(newest, stamp) if newest else stamp
        if not start <= stamp < end:
            continue
        counts["window_rows"] += 1
        try:
            record = load_json(payload)
            if not isinstance(record, dict):
                raise ValueError("Expected an object")
        except (TypeError, ValueError):
            counts["unreadable"] += 1
            continue
        yield stamp, record
    coverage.update({
        **counts, "row_limit": limit,
        "oldest_utc": oldest.isoformat() if oldest else None,
        "newest_utc": newest.isoformat() if newest else None,
        "window_bracketed": bool(oldest and oldest <= start and newest >= end),
    })


def audit(db, start, end, *, request_limit=40000, fetch_limit=20000):
    if not 0 < (end - start).total_seconds() <= 3600:
        raise ValueError("Use a nonempty window of at most one hour")
    if not 1 <= request_limit <= 100000 or not 1 <= fetch_limit <= 20000:
        raise ValueError("Request and metadata row limits exceed the audit bounds")
    requests, fetches = {}, {}
    counts = Counter(requests=0, successful=0, cold_start_fallbacks=0, popularity=0,
                     preparation_attempted=0, missing_user_ids=0, requested_user_ids=0,
                     user_fetches=0, invalid_fetch_records=0)
    reasons, methods, admissions, versions, statuses, errors = (Counter() for _ in range(6))
    latencies, cold_latencies, fetch_latencies = [], [], []
    for _, record in window_records(db, "recommendation_requests", start, end, request_limit, requests):
        counts["requests"] += 1
        successful = record.get("status") == 200 and record.get("response_complete") is True
        counts["successful"] += int(successful)
        reason = record.get("fallback_reason")
        cold = successful and reason in COLD_FALLBACKS
        counts["cold_start_fallbacks"] += int(cold)
        counts["popularity"] += int(successful and record.get("serving_method") == "popularity")
        counts["preparation_attempted"] += int(record.get("preparation_attempted") is True)
        methods[str(record.get("serving_method") or "unrecorded")] += 1
        reasons[str(reason or "none")] += 1
        admission = record.get("preparation_admission")
        admissions[str(admission or (
            "not_requested" if "preparation_admission" in record else "unrecorded"
        ))] += 1
        identity = record.get("versions") or {}
        versions[str(identity.get("serving") or "unrecorded")] += 1
        latency = record.get("latency_ms")
        if type(latency) in (int, float) and math.isfinite(latency) and latency >= 0:
            latencies.append(latency)
            if cold:
                cold_latencies.append(latency)
    for stamp, record in window_records(db, "metadata_fetches", start, end, fetch_limit, fetches):
        if record.get("entity_type") != "user" or record.get("source_id") != COURSE_METADATA_SOURCE:
            continue
        requested, missing = record.get("requested_ids"), record.get("missing_ids")
        if (not isinstance(requested, list) or not isinstance(missing, list)
                or not all(isinstance(item, str) for item in requested + missing)
                or len(set(requested)) != len(requested) or len(set(missing)) != len(missing)
                or not set(missing).issubset(requested)):
            counts["invalid_fetch_records"] += 1
            continue
        counts["user_fetches"] += 1
        counts["requested_user_ids"] += len(requested)
        counts["missing_user_ids"] += len(missing)
        statuses[str(record.get("http_status"))] += 1
        errors[str(record.get("error_type") or "none")] += 1
        try:
            elapsed = (utc(record["finished_at"]) - stamp).total_seconds() * 1000
            if elapsed < 0:
                raise ValueError("Fetch finished before it started")
            fetch_latencies.append(elapsed)
        except (KeyError, TypeError, ValueError):
            counts["invalid_fetch_timestamps"] += 1
    request_covered = (requests["window_bracketed"] and not requests["unreadable"]
                       and not requests["invalid_timestamps"])
    covered = (request_covered and fetches["window_bracketed"] and not fetches["unreadable"]
               and not fetches["invalid_timestamps"] and not counts["invalid_fetch_records"])
    total = counts["requests"]
    return {
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "window_start_utc": start.isoformat(), "window_end_utc": end.isoformat(),
        "coverage": {"requests": requests, "metadata_fetches": fetches},
        "counts": dict(counts), "serving_versions": dict(versions),
        "methods": dict(methods), "fallback_reasons": dict(reasons),
        "preparation_admissions": dict(admissions),
        "metadata_http_statuses": dict(statuses), "metadata_errors": dict(errors),
        "missing_user_lookups_per_1000_requests": (
            1000 * counts["missing_user_ids"] / total if covered and total else None
        ),
        "cold_start_fallback_share": (
            counts["cold_start_fallbacks"] / total if request_covered and total else None
        ),
        "deferred_budget_share": (
            admissions["deferred_budget"] / total
            if request_covered and total and not admissions["unrecorded"] else None
        ),
        "latency_ms": {
            "rows": len(latencies), "p50": percentile(latencies, 0.5),
            "p95": percentile(latencies, 0.95), "p99": percentile(latencies, 0.99),
            "cold_fallback_rows": len(cold_latencies),
            "cold_fallback_p95": percentile(cold_latencies, 0.95),
            "metadata_rows": len(fetch_latencies),
            "metadata_p95": percentile(fetch_latencies, 0.95),
        },
        "limits": [
            "Denominator is retained backend requests, including retries, not unique public requests.",
            "Missing IDs include absent, rejected, and temporarily unavailable metadata, not proven fake users.",
            "Metadata totals include Kafka, refresh, and public work; they are not request-attributed.",
            "Timestamp bounds do not establish complete ingestion or successful request logging.",
            "API latency excludes gateway/network time; proxy addresses do not identify the original caller.",
            "No raw IDs, descriptions, addresses, headers, or provider responses are exported.",
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=utc)
    parser.add_argument("--end", type=utc)
    parser.add_argument("--request-limit", type=int, default=40000)
    parser.add_argument("--fetch-limit", type=int, default=20000)
    parser.add_argument("--storage-path", type=Path,
                        default=Path(os.getenv("STORAGE_PATH", "/app/state/events/events.sqlite3")))
    args = parser.parse_args()
    end = args.end or datetime.now(timezone.utc) - timedelta(minutes=5)
    start = args.start or end - timedelta(minutes=10)
    with closing(sqlite3.connect(args.storage_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        deadline = time.monotonic() + 30
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 10000)
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        try:
            output = audit(db, start, end, request_limit=args.request_limit, fetch_limit=args.fetch_limit)
        except ValueError as error:
            parser.error(str(error))
    print(json.dumps(output, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
