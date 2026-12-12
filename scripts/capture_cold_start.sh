#!/usr/bin/env bash
# Read the shared database once and record both slots' identities and logging health.
set -euo pipefail
bundle=$(cd "$(dirname "$0")/.." && pwd)
before=$(python3 - <<'PY'
import json
from urllib.error import HTTPError
from urllib.request import urlopen

slots = {}
for slot, port in (("blue", 8083), ("green", 8084)):
    slots[slot] = {}
    for endpoint in ("model", "storage"):
        try:
            response = urlopen(f"http://127.0.0.1:{port}/health/{endpoint}", timeout=5)
        except HTTPError as error:
            if endpoint != "storage" or error.code != 503:
                raise
            response = error
        with response:
            slots[slot][endpoint] = json.load(response)
            slots[slot][endpoint + "_http_status"] = response.status
with urlopen("http://127.0.0.1:8082/health/routing", timeout=5) as response:
    routing = json.load(response)
print(json.dumps({"slots": slots, "routing": routing}))
PY
)
audit=$(docker exec -i -e PYTHONPATH=/app/src recommendationmodel-api-1 \
    python - "$@" < "$bundle/src/audit_cold_start.py")
python3 - "$before" "$audit" <<'PY'
import json, sys
from urllib.request import urlopen

health, audit = map(json.loads, sys.argv[1:])
for slot, port in (("blue", 8083), ("green", 8084)):
    with urlopen(f"http://127.0.0.1:{port}/health/model", timeout=5) as response:
        after = json.load(response)
    if after != health["slots"][slot]["model"]:
        sys.exit(f"{slot} changed during capture; repeat with a stable release.")
print(json.dumps({**audit, "deployment": health}, indent=2, allow_nan=False))
PY
