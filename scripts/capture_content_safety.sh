#!/usr/bin/env bash
set -euo pipefail
umask 077
bundle=$(cd "$(dirname "$0")/.." && pwd)
phase=${1:?Pass temporary, before, or permanent}
shift
[[ $phase =~ ^(temporary|before|permanent)$ ]]
out=$(mktemp -d "$HOME/m4-$phase-$(date -u +%Y%m%dT%H%M%SZ)-XXXX")
box=recommendationmodel-api-1
date -u +%FT%TZ > "$out/captured-utc.txt"
curl -fsS --max-time 5 http://127.0.0.1:8082/health/routing > "$out/routing.json"
for port in 8083 8084; do
    curl -fsS --max-time 5 "http://127.0.0.1:$port/health/model" > "$out/model-$port.json"
done
curl -sS --max-time 5 http://127.0.0.1:8082/health/storage > "$out/storage.json"
curl -fsS --max-time 5 http://127.0.0.1:9091/report > "$out/monitoring.json"
if [[ $phase == temporary ]]; then
    find "$HOME" -maxdepth 1 -type f -name 'inc67-deploy-*.log' -exec cp -p -t "$out/" -- {} +
    # Save only the movie certification fields as seen on the course network.
    sudo docker exec -i "$box" python - <<'PY' > "$out/course-rating-check.json"
import json, os
from urllib.parse import quote
from urllib.request import urlopen
movie = "toy+story+1995"
url = os.getenv("METADATA_BASE_URL", "http://128.2.24.239:8080").rstrip("/") + "/movie/" + quote(movie, safe="")
try:
    with urlopen(url, timeout=5) as response:
        obj = json.load(response)
    entries = obj if isinstance(obj, list) else [obj]
    fields = ("mpaa_rating", "content_rating", "us_certification", "iso_3166_1", "certification", "release_dates")
    print(json.dumps({"movie": movie, "response_keys": sorted(entries[0]),
                      "certification_fields": [{k: r[k] for k in fields if k in r} for r in entries]}))
except (OSError, ValueError, IndexError, TypeError) as exc:
    print(json.dumps({"movie": movie, "lookup_error": type(exc).__name__}))
PY
fi
# Run the same read-only auditor on #67 and #68. Stage it in a private, disposable container directory.
scratch=$(sudo docker exec "$box" mktemp -d /tmp/content-audit-XXXXXXXX)
trap 'sudo docker exec "$box" rm -rf -- "$scratch"' EXIT
tar -C "$bundle/src" -cf - audit_content_safety.py content_ratings.py us_content_ratings.csv |
    sudo docker exec -i "$box" tar -xf - -C "$scratch"
sudo docker exec -e PYTHONPATH=/app/src "$box" python "$scratch/audit_content_safety.py" "$@" > "$out/safety.json"
cat "$out/safety.json"
echo "Saved to $out"
