#!/usr/bin/env bash
# Read the shared database once and record both slots' identities and logging health.
set -euo pipefail
bundle=$(cd "$(dirname "$0")/.." && pwd)
require_budget=0
if [[ ${1:-} == --require-budget ]]; then
    require_budget=1
    shift
fi
blue_volume=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/app/state/events"}}{{.Source}}{{end}}{{end}}' recommendationmodel-api-1)
green_volume=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/app/state/events"}}{{.Source}}{{end}}{{end}}' recommendationmodel-api-green-1)
[[ -n $blue_volume && $blue_volume == "$green_volume" ]] || {
    echo 'The slots do not share the expected event database volume.' >&2; exit 1;
}
before=$(python3 - "$require_budget" <<'PY'
import json
import sys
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
if sys.argv[1] == "1":
    budgets = [tuple(slot["model"]["ranking"].get(key) for key in
                     ("public_preparation_limit", "public_preparation_window_seconds"))
               for slot in slots.values()]
    if None in budgets[0] or budgets[0] != budgets[1]:
        sys.exit("Both slots must advertise the same public preparation budget.")
print(json.dumps({"slots": slots, "routing": routing, "shared_event_volume_verified": True}))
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
with urlopen("http://127.0.0.1:8082/health/routing", timeout=5) as response:
    if json.load(response) != health["routing"]:
        sys.exit("Routing changed during capture; repeat with stable routing.")
print(json.dumps({**audit, "deployment": health}, indent=2, allow_nan=False))
PY
