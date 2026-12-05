"""Measure popularity concentration using bounded, read-only production telemetry."""

import argparse
import csv
import gzip
import json
import os
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import urlopen

from evaluate_online import has_subsequent_watch, subsequent_hit, utc
from services.versions import file_version
from storage.payloads import load_json


FOLLOW_UP = timedelta(hours=1)
SOURCE = ("cmu-movielog", "movielog2")


def share(hits, total):
    return {"count": hits, "total": total, "share": hits / total if total else None}


def freeze_cohort(model_path, model_version):
    import numpy as np

    with np.load(model_path, allow_pickle=False) as model:
        movies, popularity = model["movie_ids"], model["popularity"]
    if (movies.ndim != 1 or movies.shape != popularity.shape or len(set(movies)) != len(movies)
            or not np.isfinite(popularity).all() or (popularity < 0).any()):
        raise ValueError("Invalid movie IDs or popularity in the model artifact")
    eligible = sorted(
        ((str(movie), float(value)) for movie, value in zip(movies, popularity) if value > 0),
        key=lambda item: (-item[1], item[0]),
    )
    if not eligible:
        raise ValueError("The model has no positive-popularity titles")
    return {
        "source_model": model_version,
        "rule": "top 10% of positive-popularity model titles, rounded up; ties by movie ID",
        "eligible_title_count": len(eligible),
        "movie_ids": [movie for movie, _ in eligible[: (len(eligible) + 9) // 10]],
    }


def ranked_movies(record):
    items = record.get("recommendations")
    if not isinstance(items, list) or len(items) != 20:
        return None
    movies = []
    for rank, item in enumerate(items, 1):
        if (not isinstance(item, dict) or type(item.get("rank")) is not int or item["rank"] != rank
                or not isinstance(item.get("movie_id"), str) or not item["movie_id"]):
            return None
        movies.append(item["movie_id"])
    return tuple(movies) if len(set(movies)) == 20 else None


def collect_requests(db, start, end, model, serving, limit):
    counts, observed_versions = Counter({"feedback_promotions": 0}), Counter()
    impressions = set()
    oldest = newest = None
    # Scope by the rowid tail first. The live request table has no global time index.
    rows = db.execute("""
        WITH tail AS MATERIALIZED (
            SELECT rowid, started_at FROM recommendation_requests ORDER BY rowid DESC LIMIT ?
        )
        SELECT started_at, CASE WHEN started_at >= ? AND started_at < ? THEN
            (SELECT record_json FROM recommendation_requests WHERE rowid = tail.rowid) END AS payload
        FROM tail
    """, (limit, start.isoformat(), end.isoformat()))
    for raw_stamp, payload in rows:
        counts["tail_rows"] += 1
        try:
            stamp = utc(raw_stamp)
        except ValueError:
            counts["bad_timestamps"] += 1
            continue
        oldest = min(oldest, stamp) if oldest else stamp
        newest = max(newest, stamp) if newest else stamp
        if not start <= stamp < end:
            continue
        counts["window_rows"] += 1
        try:
            record = load_json(payload)
        except (ValueError, TypeError):
            counts["unreadable"] += 1
            continue
        if not isinstance(record, dict):
            counts["unreadable"] += 1
            continue
        if record.get("status") != 200 or record.get("response_complete") is not True:
            counts["failed_or_incomplete"] += 1
            continue
        if record.get("serving_method") != "ease":
            counts["other_serving_method"] += 1
            continue
        versions = record.get("versions") or {}
        observed_versions[versions.get("serving") or "unrecorded"] += 1
        if versions.get("model") != model or versions.get("serving") != serving:
            counts["other_ease_version"] += 1
            continue
        user, slate = record.get("user_id"), ranked_movies(record)
        if type(user) is not int or user < 1 or slate is None:
            counts["invalid_user_or_slate"] += 1
            continue
        try:
            finished = utc(record.get("finished_at"))
            if not stamp <= finished:
                raise ValueError("Response completed before it started")
        except ValueError:
            counts["bad_completion_timestamp"] += 1
            continue
        if finished >= end:
            counts["completed_after_window"] += 1
            continue
        impression = user, finished, slate
        if impression in impressions:
            counts["duplicates"] += 1
            continue
        impressions.add(impression)
        rank = record.get("feedback_promoted_from_rank")
        if type(rank) is int and 11 <= rank <= 20:
            counts["feedback_promotions"] += 1
    return impressions, {
        **counts,
        "oldest_utc": oldest.isoformat() if oldest else None,
        "newest_utc": newest.isoformat() if newest else None,
        "window_bracketed": bool(oldest and oldest <= start and newest >= end),
        "observed_ease_serving_versions": dict(observed_versions),
    }


def collect_watches(db, users, start, end, limit):
    partitions = [row[0] for row in db.execute("""
        SELECT partition FROM live_event_cursors WHERE source_id=? AND topic=? ORDER BY partition
    """, SOURCE)]
    if not partitions or limit < len(partitions):
        raise ValueError("Missing Kafka partitions or the event cap is smaller than the partition count")
    watches, coverage = defaultdict(set), {}
    quota = limit // len(partitions)
    for partition in partitions:
        oldest = newest = None
        rows_read = 0
        # The primary key supplies the bounded offset tail. Parsed watch rows
        # already have validated IDs, so we do not read the compressed payloads.
        rows = db.execute("""
            SELECT event_timestamp, event_type, parse_status, user_id, movie_id
            FROM kafka_events WHERE source_id=? AND topic=? AND partition=?
            ORDER BY offset DESC LIMIT ?
        """, (*SOURCE, partition, quota))
        for raw_stamp, kind, status, user, movie in rows:
            rows_read += 1
            try:
                stamp = utc(raw_stamp)
            except ValueError:
                continue
            oldest = min(oldest, stamp) if oldest else stamp
            newest = max(newest, stamp) if newest else stamp
            if kind == "watch" and status == "parsed" and user in users and movie and start <= stamp < end:
                watches[user, movie].add(stamp)
        coverage[str(partition)] = {
            "rows_read": rows_read,
            "oldest_utc": oldest.isoformat() if oldest else None,
            "newest_utc": newest.isoformat() if newest else None,
            "window_bracketed": bool(oldest and oldest <= start and newest >= end),
        }
    return {pair: sorted(stamps) for pair, stamps in watches.items()}, coverage


def summarize(impressions, watches, popular, *, covered):
    response_times = defaultdict(set)
    top_10_slots = popular_slots = hits = 0
    for user, stamp, slate in impressions:
        response_times[user].add(stamp)
        top_10_slots += len(slate[:10])
        popular_slots += sum(movie in popular for movie in slate[:10])
        hits += subsequent_hit(slate, user, stamp, watches, FOLLOW_UP)
    following_pairs = {
        (user, movie) for (user, movie), times in watches.items()
        if any(has_subsequent_watch(times, stamp, FOLLOW_UP) for stamp in response_times[user])
    }
    watch_share = share(sum(movie in popular for _, movie in following_pairs), len(following_pairs))
    hit_rate = share(hits, len(impressions))
    if not covered:
        watch_share["share"] = hit_rate["share"] = None
    return {
        "unique_users": len(response_times),
        "top_10_concentration": share(popular_slots, top_10_slots),
        "subsequent_watch_pair_concentration": watch_share,
        "one_hour_hit_rate_at_20": hit_rate,
    }


def training_summary(model_path, model_version, popular):
    manifest = json.loads(model_path.with_name("artifact-manifest.json").read_text(encoding="utf-8"))
    if "sha256:" + manifest["model"]["sha256"] != model_version:
        raise ValueError("The slot manifest does not match the model artifact")
    training = manifest.get("training", {})
    result = {key: training.get(key) for key in (
        "dataset_version", "actual_training_start", "actual_training_end", "reference_model_sha256",
    )}
    result["pipeline_revision"] = manifest.get("code_revision")
    if not training.get("data_directory"):
        return {**result, "status": "no_retained_training_directory_in_manifest"}
    directory = Path(training["data_directory"])
    for name in ("movies.csv.gz", "events.csv.gz"):
        path = directory / name
        expected = training.get("files", {}).get(name)
        if not path.is_file() or not expected or file_version(path) != "sha256:" + expected:
            return {**result, "status": "training_file_missing_or_checksum_mismatch", "file": name}
    with gzip.open(directory / "movies.csv.gz", "rt", encoding="utf-8", newline="") as handle:
        catalog = {row["movie_id"] for row in csv.DictReader(handle)}
    with gzip.open(directory / "events.csv.gz", "rt", encoding="utf-8", newline="") as handle:
        pairs = {(row["user_id"], row["movie_id"]) for row in csv.DictReader(handle)}
    return {
        **result,
        "status": "verified",
        "catalog_title_concentration": share(len(popular & catalog), len(catalog)),
        "training_pair_concentration": share(sum(movie in popular for _, movie in pairs), len(pairs)),
    }


def audit(storage, model_path, model_version, serving, cohort, start, end, request_limit, event_limit):
    observation_end = end + FOLLOW_UP
    with closing(sqlite3.connect(storage.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        deadline = time.monotonic() + 30
        db.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
        db.execute("BEGIN")
        impressions, requests = collect_requests(db, start, end, model_version, serving, request_limit)
        watches, partitions = collect_watches(db, {user for user, _, _ in impressions},
                                             start, observation_end, event_limit)
    covered = requests["window_bracketed"] and all(p["window_bracketed"] for p in partitions.values())
    popular = set(cohort["movie_ids"])
    metrics = summarize(impressions, watches, popular, covered=covered)
    metrics["rank_10_promotion_rate"] = share(requests["feedback_promotions"], len(impressions))
    return {
        "window": {"start_inclusive_utc": start.isoformat(), "end_exclusive_utc": end.isoformat(),
                   "watch_observation_end_utc": observation_end.isoformat()},
        "serving_version": serving,
        "model_version": model_version,
        "cohort": cohort,
        "coverage": {"request_limit": request_limit, "event_limit": event_limit, "requests": requests,
                     "kafka_partitions": partitions, "follow_up_bracketed": covered},
        "metrics": metrics,
        "training_snapshot": training_summary(model_path, model_version, popular),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage-path", type=Path, default=os.getenv("STORAGE_PATH", "/app/state/events/events.sqlite3"))
    parser.add_argument("--model-path", type=Path, default=os.getenv("MODEL_PATH", "/app/models/recommender.npz"))
    parser.add_argument("--serving-version", help="Recorded serving version; defaults to this API slot's live version")
    parser.add_argument("--cohort-from", type=Path, help="Baseline JSON containing the frozen cohort for a later window")
    parser.add_argument("--end", type=utc, help="Exclusive window end in UTC; defaults to 65 minutes ago")
    parser.add_argument("--window-minutes", type=int, default=10)
    parser.add_argument("--request-limit", type=int, default=60_000)
    parser.add_argument("--event-limit", type=int, default=320_000)
    args = parser.parse_args()
    if min(args.window_minutes, args.request_limit, args.event_limit) < 1:
        parser.error("Window duration and row caps must be positive")
    captured = datetime.now(timezone.utc)
    end = args.end or captured.replace(second=0, microsecond=0) - timedelta(minutes=65)
    if end + FOLLOW_UP > captured:
        parser.error("The recommendation window needs a full hour of follow-up")
    try:
        model_version = file_version(args.model_path)
        serving = args.serving_version
        if not serving:
            with urlopen("http://127.0.0.1:8082/health/model", timeout=5) as response:
                versions = json.load(response)["versions"]
            if versions.get("model") != model_version or not versions.get("serving"):
                raise ValueError("The local slot has no serving receipt for the model artifact")
            serving = versions["serving"]
        if args.cohort_from:
            cohort = json.loads(args.cohort_from.read_text(encoding="utf-8"))["cohort"]
            ids = cohort["movie_ids"]
            if not isinstance(ids, list) or not ids or not all(isinstance(movie, str) and movie for movie in ids):
                raise ValueError("The baseline file has no valid frozen cohort")
        else:
            cohort = freeze_cohort(args.model_path, model_version)
        report = audit(args.storage_path, args.model_path, model_version, serving, cohort,
                       end - timedelta(minutes=args.window_minutes), end, args.request_limit, args.event_limit)
    except (ValueError, OSError, sqlite3.Error, KeyError) as error:
        parser.exit(1, f"Feedback audit failed ({type(error).__name__}): {error}\n")
    print(json.dumps({"captured_at_utc": captured.isoformat(), **report}, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
