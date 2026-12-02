#!/usr/bin/env bash
# Run from a release assembled by package_content_filter.py.
set -Eeuo pipefail
resume=false
intended_primary=
if [[ ${1:-} == --resume ]]; then
    [[ $# == 3 && ( $3 == blue || $3 == green ) ]] || { echo 'Usage: --resume RELEASE_DIRECTORY ORIGINAL_PRIMARY' >&2; exit 2; }
    bundle=$(cd "$2" && pwd)
    intended_primary=$3
    resume=true
    shift 3
else
    bundle=$(cd "$(dirname "$0")/.." && pwd)
fi
project=recommendationmodel
cd /home/production
exec 9>"/tmp/$project-model-update.lock"
flock -n 9 || { echo 'An update or experiment transition is running.'; exit 1; }
box() { printf '%s-%s-1' "$project" "$1"; }
dc() {
    local svc=$1 files f
    shift
    files=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project.config_files"}}' "$(box "$svc")")
    local -a args=() configs
    IFS=, read -ra configs <<< "$files"
    for f in "${configs[@]}"; do test -f "$f"; args+=(-f "$f"); done
    docker compose --project-name "$project" --project-directory /home/production --env-file /home/production/.env "${args[@]}" "$@"
}
release=$(cat "$bundle/revision")
[[ $release =~ ^[a-f0-9]{40}$ ]] || { echo 'Invalid release revision.' >&2; exit 1; }
(cd "$bundle" && sha256sum --quiet -c checksums)
install_panel() {
    local provision
    provision=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/etc/grafana/provisioning"}}{{.Source}}{{end}}{{end}}' "$(box grafana)") || return 1
    [[ -n $provision ]] || { echo 'Grafana provisioning mount unavailable.' >&2; return 1; }
    python3 "$bundle/scripts/install_content_filter_panel.py" "$provision/dashboards/m3-production.json" \
        "$bundle/monitoring/grafana/provisioning/dashboards/m3-production.json"
}
if [[ ${1:-} == --dashboard-only && $# == 1 ]]; then install_panel; exit; fi
[[ $# == 0 ]] || { echo 'Usage: deploy_content_filter.sh [--dashboard-only | --resume RELEASE_DIRECTORY ORIGINAL_PRIMARY]' >&2; exit 2; }
current_primary=$(curl -fsS --max-time 5 http://127.0.0.1:8082/health/routing | python3 -c '
import json,sys
r=json.load(sys.stdin)
if r.get("experiment") or r["secondary_percent"] or r["primary"] not in ("blue","green"):
    sys.exit("Coordinate the active experiment or split before rolling out.")
print(r["primary"])')
primary=${intended_primary:-$current_primary}
if [[ $primary == blue ]]; then first=api-green; second=api; next=green; else first=api; second=api-green; next=blue; fi
# Protect host-side changes, including colleagues' work on the shared VM.
while read -r before temporary after path; do
    file="/home/production/$path"
    actual=absent
    if [[ -f $file ]]; then actual=$(sed 's/\r$//' "$file" | sha256sum | cut -d' ' -f1); fi
    [[ $actual == "$before" || $actual == "$temporary" || $actual == "$after" ]] || {
        echo "Local changes to $file. Stopped before rollout."; exit 1; }
done < "$bundle/host-manifest"
candidate() { docker image inspect --format '{{.Id}}' "$project-inc68-$1:$release"; }
running_image() { docker inspect --format '{{.Image}}' "$(box "$1")"; }
for svc in "$first" "$second" monitoring; do
    base=$(running_image "$svc")
    original=$(docker inspect --format '{{.Config.Image}}' "$(box "$svc")")
    [[ ${original%:latest} == "$project-$svc" ]] || { echo "Unexpected image $original"; exit 1; }
    dc "$svc" config --quiet
    old="$project-inc68-previous-$svc:$release"
    if [[ $resume == true ]]; then
        want=$(candidate "$svc")
        prior=$(docker image inspect --format '{{.Id}}' "$old")
        [[ $base == "$want" || $base == "$prior" ]] || { echo "An unrelated $svc image is running; inspect before resuming." >&2; exit 1; }
        if [[ $svc == "$first" && $base != "$want" ]]; then
            echo "The $next slot is not running the staged image for $release." >&2; exit 1
        fi
        continue
    fi
    docker exec "$(box "$first")" python -c '
import os,shutil,sys
free=shutil.disk_usage(os.path.dirname(os.environ["STORAGE_PATH"])).free
headroom=free-int(os.environ["STORAGE_MIN_FREE_BYTES"])
print(f"Headroom above the write cutoff: {headroom/2**30:.2f} GiB")
if headroom < 128*2**20: sys.exit("Too little headroom for a release layer")'
    if ! docker image inspect "$old" >/dev/null 2>&1; then docker tag "$base" "$old"; fi
    docker build --pull=false --build-arg "BASE=$old" -t "$project-inc68-$svc:$release" "$bundle"
done
update() {
    local svc=$1 prior
    if [[ $resume == true && $(running_image "$svc") == "$(candidate "$svc")" ]]; then
        echo "Keeping existing $svc container on the requested image."
        return
    fi
    prior=$(docker exec "$(box "$svc")" printenv APP_REVISION || true)
    docker tag "$project-inc68-$svc:$release" "$project-$svc:latest"
    APP_REVISION="${prior%%+inc*}+inc68.$release" dc "$svc" up -d --no-deps --no-build --force-recreate "$svc"
}
probe() { docker exec -e PYTHONPATH=/app/src "$(box "$1")" python /app/scripts/probe_content_filter.py "$2" "${@:3}"; }
diagnose_receipt() {
    local slot=$1 receipt=$2 svc=api port=8083
    if [[ $slot == green ]]; then svc=api-green; port=8084; fi
    echo "Storage state on $slot and receipt $receipt:" >&2
    curl -sS --max-time 5 "http://127.0.0.1:$port/health/storage" >&2 || true
    echo >&2
    local query='import json, os, sqlite3, sys
from pathlib import Path
p=Path(os.environ["STORAGE_PATH"]).resolve()
wal=Path(str(p)+"-wal")
with sqlite3.connect(p.as_uri()+"?mode=ro", uri=True, timeout=2) as db:
    row=db.execute("SELECT started_at FROM recommendation_requests WHERE request_id=?", (sys.argv[1],)).fetchone()
print(json.dumps({"container":sys.argv[2], "db_path":str(p), "db_inode":p.stat().st_ino, "receipt_at":row[0] if row else None,
                  "wal_bytes":wal.stat().st_size if wal.exists() else 0, "wal_limit_bytes":os.getenv("STORAGE_MAX_WAL_BYTES","4294967296")}))'
    docker exec "$(box "$svc")" python -c "$query" "$receipt" "$svc" >&2 || true
    dc "$first" run --rm --no-deps -T model-update -c "$query" "$receipt" model-update >&2 || true
    docker logs --since 45m --tail 1500 "$(box "$svc")" 2>&1 | grep -Ei 'request (log|storage|capture)|database is locked' | tail -8 >&2 || true
}
switch() {
    local result
    if result=$(dc "$first" run --rm --no-deps -T model-update src/deployment.py switch "$1" 2>&1); then
        printf '%s\n' "$result"
    else
        printf '%s\n' "$result" >&2
        if [[ $result =~ request=([a-f0-9]{32}) ]]; then
            diagnose_receipt "$1" "${BASH_REMATCH[1]}"
        fi
        return 1
    fi
}
update "$first"
probe "$first" http://127.0.0.1:8082
if [[ $current_primary == "$next" || $resume != true || $(running_image "$second") != "$(candidate "$second")" ]]; then
    if [[ $current_primary != "$next" ]]; then switch "$next"; fi
    if ! probe "$first" http://gateway:8082 --gateway; then
        echo 'Public probe failed; inspect the verified slots and routing.' >&2
        if [[ $current_primary == "$primary" ]]; then switch "$primary"; fi
        exit 1
    fi
    current_primary=$next
fi
update "$second"
probe "$second" http://127.0.0.1:8082
if [[ $current_primary != "$primary" ]]; then switch "$primary"; fi
if ! probe "$second" http://gateway:8082 --gateway; then
    echo 'Final public safety check failed. Restoring the verified standby.' >&2
    switch "$next"
    exit 1
fi
while read -r before temporary after path; do
    install -D -m 644 "$bundle/$path" "/home/production/$path"
done < "$bundle/host-manifest"
echo "Permanent policy verified on both slots and the public gateway at $(date -u +%FT%TZ)."
update monitoring
curl --retry 15 --retry-connrefused --retry-delay 1 -fsS --max-time 5 http://127.0.0.1:9091/metrics | grep '^mlip_content_filtered_share '
if ! install_panel; then
    echo 'API verification succeeded. To retry the Grafana change alone, run this script with --dashboard-only.' >&2
    exit 1
fi
echo 'Both slots and the public gateway passed. Grafana reloads its dashboard within a minute.'
