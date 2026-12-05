#!/usr/bin/env bash
# Capture the fixed window from the rollout receipt once Kafka has had time to ingest it.
set -euo pipefail
bundle=$(cd "$(dirname "$0")/.." && pwd)
receipt=${1:?Usage: capture_feedback_rerank.sh ROLLOUT_JSON [audit options]}
shift
args=$(python3 - "$receipt" <<'PY'
import json, sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import urlopen

r = json.loads(Path(sys.argv[1]).read_bytes())
due = r["capture_after_utc"]
if datetime.now(timezone.utc) < datetime.fromisoformat(due):
    sys.exit(f"Run this capture at or after {due}.")
port = {"api": 8083, "api-green": 8084}[r["service"]]
with urlopen(f"http://127.0.0.1:{port}/health/model", timeout=5) as response:
    versions = json.load(response)["versions"]
if versions.get("model") != r["model_version"] or versions.get("serving") != r["serving_version"]:
    sys.exit("The original captured slot has since changed. Preserve the rollout receipt and inspect the slots.")
print(r["service"], r["serving_version"], r["window_end_utc"])
PY
)
read -r service serving end <<< "$args"
docker exec -i -e PYTHONPATH=/app/src "recommendationmodel-$service-1" python - \
    --cohort-from /app/verification/m4-feedback-baseline-2026-12-05.json \
    --serving-version "$serving" --end "$end" "$@" < "$bundle/src/audit_feedback_loop.py"
