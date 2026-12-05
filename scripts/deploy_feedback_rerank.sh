#!/usr/bin/env bash
# Use the current primary's verified image and model, with the standby serving during its restart.
set -euo pipefail
usage() { echo 'Usage: deploy_feedback_rerank.sh [--resume blue|green] SERVING_PATCH COMMIT_SHA' >&2; exit 2; }
resume_slot=
if [[ ${1:-} == --resume ]]; then
    [[ $# == 4 && ( $2 == blue || $2 == green ) ]] || usage
    resume_slot=$2
    shift 2
fi
[[ $# == 2 && $2 =~ ^[0-9a-f]{40}$ ]] || usage
patch=$(realpath "$1")
revision=$2
bundle=$(cd "$(dirname "$0")/.." && pwd)
baseline=verification/m4-feedback-baseline-2026-12-05.json
project=recommendationmodel
gateway=http://127.0.0.1:8082
cd /home/production
exec 9>"/tmp/$project-model-update.lock"
flock -n 9 || { echo 'Another model update or traffic switch is running.' >&2; exit 1; }

current_slot() { curl -fsS --max-time 5 "$gateway/health/routing" | python3 -c '
import json, sys
r = json.load(sys.stdin)
if r["primary"] not in ("blue", "green") or r["secondary_percent"] or r.get("experiment"):
    sys.exit("Coordinate the current routing or experiment before this rollout.")
print(r["primary"])'; }
active=$(current_slot)
slot=${resume_slot:-$active}
case "$slot" in
    blue) service=api; port=8083; standby=green; standby_service=api-green ;;
    green) service=api-green; port=8084; standby=blue; standby_service=api ;;
esac
box="$project-$service-1"
old_image="$project-feedback-before-$service:$revision"
new_image="$project-feedback-$service:$revision"
if [[ -n $resume_slot ]]; then
    [[ $active == "$standby" ]] || { echo 'Resume requires the standby to be serving.' >&2; exit 1; }
    staged_image=$(docker inspect --format '{{.Image}}' "$box")
    expected_image=$(docker image inspect --format '{{.Id}}' "$new_image")
    staged_revision=$(docker exec "$box" printenv APP_REVISION)
    [[ $staged_image == "$expected_image" && $staged_revision == *"+feedback.$revision" ]] || {
        echo 'The original slot is not running the staged feedback release.' >&2; exit 1;
    }
    before=$(docker exec -i -e PYTHONPATH=/app/src "$box" python - <<'PY'
import json, os
from pathlib import Path

from feedback_rerank import BASELINE
from provenance import manifest_name
from storage.profiles import content_version

version = json.loads(BASELINE.read_bytes())["serving_version"]
path = Path(os.environ["PROVENANCE_DIRECTORY"]) / manifest_name(version)
receipt = json.loads(path.read_bytes())
if receipt["served_version"] != version or content_version(receipt["identity"]) != version:
    raise ValueError("Unexpected retained baseline serving version")
print(json.dumps({"versions": {"serving": version, "model": receipt["identity"]["model"]},
                  "ranking": receipt["identity"]["ranking"]}))
PY
    )
else
    before=$(curl -fsS --max-time 5 "http://127.0.0.1:$port/health/model")
fi
python3 - "$bundle/$baseline" "$before" <<'PY'
import json, sys
from pathlib import Path

baseline = json.loads(Path(sys.argv[1]).read_bytes())
live = json.loads(sys.argv[2])
for name in ("model", "serving"):
    if live["versions"].get(name) != baseline[name + "_version"]:
        sys.exit(f"The primary {name} differs from the baseline: {live['versions'].get(name)}")
if live["ranking"].get("content_policy", {}).get("id") != "us-age-v1":
    sys.exit("The active slot does not have the expected age-safety policy.")
PY
git apply --check --whitespace=nowarn "$patch"
if [[ -e $baseline ]] && ! cmp -s "$baseline" "$bundle/$baseline"; then
    echo 'The host already has a different frozen baseline file.' >&2
    exit 1
fi

config_files=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project.config_files"}}' "$box")
[[ -n $config_files ]] || { echo 'The active container has no Compose config-file receipt.' >&2; exit 1; }
IFS=, read -ra configs <<< "$config_files"
compose=(docker compose --project-name "$project" --project-directory /home/production --env-file /home/production/.env)
for config in "${configs[@]}"; do
    test -f "$config"
    compose+=(-f "$config")
done
"${compose[@]}" config --quiet
switch() { "${compose[@]}" run --rm --no-deps -T model-update src/deployment.py switch "$1"; }
probe() {
    local container=$1
    shift
    docker exec -i -e PYTHONPATH=/app/src "$container" python - "$@" < "$bundle/scripts/probe_content_filter.py"
}
if [[ -z $resume_slot ]]; then
    image_name=$(docker inspect --format '{{.Config.Image}}' "$box")
    [[ ${image_name%:latest} == "$project-$service" ]] || { echo "Unexpected image: $image_name" >&2; exit 1; }
    base_image=$(docker inspect --format '{{.Image}}' "$box")
    docker tag "$base_image" "$old_image"
    docker build --pull=false --build-arg "BASE=$old_image" -t "$new_image" -f - "$bundle" >&2 <<'DOCKERFILE'
ARG BASE
FROM ${BASE}
COPY --chown=10001:10001 src/feedback_rerank.py /app/src/feedback_rerank.py
COPY --chown=10001:10001 src/api/request_logging.py /app/src/api/request_logging.py
COPY --chown=10001:10001 src/models/serving.py /app/src/models/serving.py
COPY --chown=10001:10001 src/services/recommendation.py /app/src/services/recommendation.py
COPY --chown=10001:10001 verification/m4-feedback-baseline-2026-12-05.json /app/verification/
DOCKERFILE

    probe "$project-$standby_service-1" http://127.0.0.1:8082 >&2
    switch "$standby" >&2
    prior_revision=$(docker exec "$box" printenv APP_REVISION || true)
    docker tag "$new_image" "$project-$service:latest"
    APP_REVISION="${prior_revision:-unknown}+feedback.$revision" \
        "${compose[@]}" up -d --no-deps --no-build --force-recreate "$service" >&2
else
    echo "Resuming from staged $service while $standby serves." >&2
fi
probe "$box" http://127.0.0.1:8082 >&2
after=$(curl -fsS --max-time 5 "http://127.0.0.1:$port/health/model")
python3 - "$before" "$after" "$bundle/$baseline" <<'PY'
import hashlib, json, sys
from pathlib import Path

before, after = (json.loads(item) for item in sys.argv[1:3])
cohort = json.loads(Path(sys.argv[3]).read_bytes())["cohort"]
ids = json.dumps(sorted(cohort["movie_ids"]), ensure_ascii=False, separators=(",", ":"))
expected = "sha256:" + hashlib.sha256(ids.encode()).hexdigest()
policy = after["ranking"].get("feedback_rerank", {})
if (not after["versions"].get("serving") or after["versions"]["serving"] == before["versions"]["serving"]
        or after["versions"]["model"] != before["versions"]["model"]
        or after["ranking"]["content_policy"] != before["ranking"]["content_policy"]
        or after["ranking"].get("licensing") != before["ranking"].get("licensing")
        or policy.get("id") != "popularity-feedback-v1" or policy.get("cohort_version") != expected
        or policy.get("relative_score_margin") != 0.10):
    sys.exit("The replacement version did not verify against the baseline and rerank policy.")
PY

if [[ -n $resume_slot ]]; then
    switch_errors=$(mktemp)
    trap 'rm -f -- "$switch_errors"' EXIT
    if receipt=$(switch "$slot" 2> "$switch_errors"); then
        cat "$switch_errors" >&2
    else
        cat "$switch_errors" >&2
        if ! grep -Fq 'Request log was not persisted within 30 seconds' "$switch_errors" ||
           [[ $(current_slot) != "$standby" ]]; then
            exit 1
        fi
        echo 'The standby is still serving. Retrying the switch once with a new request receipt.' >&2
        receipt=$(switch "$slot")
    fi
else
    receipt=$(switch "$slot")
fi
if ! python3 -c 'import json,sys
r, h = map(json.loads, sys.argv[1:3])
if r["public_probes"][sys.argv[3]].get("served_version") != h["versions"]["serving"]:
    sys.exit("The public receipt names a different serving version.")' "$receipt" "$after" "$slot" ||
   ! probe "$box" http://gateway:8082 --gateway >&2; then
    echo 'Restoring the verified standby after the public check failed.' >&2
    switch "$standby" >&2
    exit 1
fi

git apply --whitespace=nowarn "$patch"
install -D -m 644 "$bundle/$baseline" "$baseline"
python3 - "$receipt" "$after" "$service" "$revision" <<'PY'
import json, sys
from datetime import datetime, timedelta, timezone

receipt, health = (json.loads(item) for item in sys.argv[1:3])
verified = datetime.now(timezone.utc)
start = verified.replace(second=0, microsecond=0) + timedelta(minutes=1)
end = start + timedelta(minutes=10)
print(json.dumps({
    "release_commit": sys.argv[4], "service": sys.argv[3], "primary_slot": receipt["routing"]["primary"],
    "switched_at_utc": receipt["switched_at"], "verified_at_utc": verified.isoformat(),
    "model_version": health["versions"]["model"], "serving_version": health["versions"]["serving"],
    "policy": health["ranking"]["feedback_rerank"],
    "window_start_utc": start.isoformat(), "window_end_utc": end.isoformat(),
    "capture_after_utc": (end + timedelta(minutes=65)).isoformat(),
}, indent=2))
PY
