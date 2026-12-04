"""Build the versioned US certification cache offline, joining exact movie identifiers."""
import argparse
import csv
import gzip
import json
import re
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from content_ratings import RATINGS, SNAPSHOT, course_certification


QIDS = dict(zip(("Q18665330", "Q18665334", "Q18665339", "Q18665344", "Q18665349"), RATINGS))
ENDPOINT = "https://query.wikidata.org/sparql"


def wikidata(ids):
    values = " ".join(json.dumps(i) for i in ids if re.fullmatch(r"tt[0-9]+", i))
    query = ("SELECT DISTINCT ?id ?film ?rating WHERE { VALUES ?id { " + values
             + " } ?film wdt:P345 ?id ; wdt:P1657 ?rating . }")
    request = Request(ENDPOINT + "?" + urlencode({"query": query, "format": "json"}), headers={
        "User-Agent": "RecommendationModel-Course/1.0 (https://github.com/Revenge-of-the-Fit/RecommendationModel)",
    })
    for attempt in range(4):
        try:
            with urlopen(request, timeout=65) as response:
                return json.load(response)["results"]["bindings"]
        except HTTPError as exc:
            if attempt == 3 or exc.code not in (429, 502, 503, 504):
                raise
            time.sleep(max(int(exc.headers.get("Retry-After", "5")), 2**attempt))


def build(catalog, output, course_db=None):
    with gzip.open(catalog, "rt", encoding="utf-8", newline="") as stream:
        movies = list(csv.DictReader(stream))
    ids = sorted({m["imdb_id"] for m in movies if re.fullmatch(r"tt[0-9]+", m["imdb_id"])})
    observations = defaultdict(set)
    for offset in range(0, len(ids), 150):
        if offset:
            time.sleep(1)
        for row in wikidata(ids[offset:offset+150]):
            observations[row["id"]["value"]].add((
                row["film"]["value"].rsplit("/", 1)[-1],
                QIDS.get(row["rating"]["value"].rsplit("/", 1)[-1], "Unknown"),
            ))
    observed = datetime.now(timezone.utc).isoformat(timespec="seconds")
    course = {}
    if course_db:
        from storage.metadata import latest_snapshot
        with closing(sqlite3.connect(course_db.resolve().as_uri()+"?mode=ro", uri=True)) as db:
            for m in movies:
                snap = latest_snapshot(db, "cmu-metadata-api", "movie", m["movie_id"])
                if snap:
                    rating = course_certification(snap["record"])
                    if rating is not None:
                        course[m["movie_id"]] = (rating, "course:"+snap["snapshot_id"], snap["fetched_at"])
    counts = Counter()
    output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile("w", dir=output.parent, encoding="utf-8", newline="", delete=False) as temp:
        writer = csv.writer(temp, lineterminator="\n")
        writer.writerow(["movie_id", "imdb_id", "content_rating", "source", "observed_at"])
        for m in sorted(movies, key=lambda row: row["movie_id"]):
            found = observations[m["imdb_id"]]
            rating = "Unknown"
            if len(found) == 1:
                rating = next(iter(found))[1]
            source = "Wikidata:P1657:" + ",".join(sorted({qid for qid, _ in found}))
            stamp = observed
            if m["movie_id"] in course:
                course_rating, course_source, stamp = course[m["movie_id"]]
                if found and (rating == "Unknown" or rating != course_rating):
                    rating = "Unknown"
                    source += "|" + course_source
                else:
                    rating, source = course_rating, course_source
            writer.writerow([m["movie_id"], m["imdb_id"], rating, source, stamp])
            counts[rating] += 1
    Path(temp.name).replace(output)
    print(json.dumps({"catalog_movies": len(movies), "counts": counts, "course_certifications": len(course),
                      "unknown_percent": 100*counts["Unknown"]/len(movies)}, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True, type=Path)
    parser.add_argument("--course-db", type=Path, help="Read cached course API snapshots from this SQLite database")
    parser.add_argument("--output", type=Path, default=SNAPSHOT)
    args = parser.parse_args()
    build(args.catalog, args.output, args.course_db)
