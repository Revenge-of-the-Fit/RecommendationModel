"""Check the loaded snapshot and the actual recommendation response on a production slot."""
import hashlib
import json
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen

from audit_content_safety import read_table
from content_ratings import ALLOWED, SNAPSHOT, ContentPolicy, enriched_rating
import os
import pandas as pd


def probe(base, gateway=False):
    folder = Path(os.getenv("DATA_DIRECTORY", "/app/data"))
    movies = pd.DataFrame(read_table(folder, "movies.csv.gz"))
    movies["content_rating"] = [enriched_rating(r["movie_id"], r) for r in movies.to_dict("records")]
    users = pd.DataFrame(read_table(folder, "users.csv.gz"))
    users["user_id"] = users.user_id.astype(int)
    policy = ContentPolicy(movies, users)
    if not gateway:
        deadline = time.monotonic()+900
        while True:
            try:
                with urlopen(base+"/health/model", timeout=3) as response:
                    model = json.load(response)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(3)
        version = "sha256:"+hashlib.sha256(SNAPSHOT.read_bytes()).hexdigest()
        if model["ranking"].get("content_policy", {}).get("ratings_version") != version:
            raise SystemExit("Unexpected policy or certification snapshot")
    path = os.environ["STORAGE_PATH"]
    probes = {"unknown": 2**63-1}
    for uid, prior in policy.bands.items():
        if prior in {"under_13", "13_to_17"} and prior not in probes and policy.serving_band(uid, path) == prior:
            probes[prior] = uid
    if set(probes) != set(ALLOWED):
        raise SystemExit("Could not verify both minor age bands in the mounted data")
    for band, uid in probes.items():
        for fast in ([False] if gateway else [True, False]):
            req = Request(base+"/recommend/"+str(uid), headers={"x-fast-fallback": "1"} if fast else {})
            with urlopen(req, timeout=4) as response:
                ids = response.read().decode().strip().split(",")
                trace = response.headers.get("x-request-id")
            if len(ids) != 20 or len(set(ids)) != 20 or any(policy.ratings.get(i) not in ALLOWED[band] for i in ids):
                raise SystemExit(f"Unexpected response for {band}, fast={fast}, request={trace}")
            print(f"PASS {band} fast={fast} unique_allowed={len(ids)} request={trace}", flush=True)


if __name__ == "__main__":
    probe(sys.argv[1], "--gateway" in sys.argv)
