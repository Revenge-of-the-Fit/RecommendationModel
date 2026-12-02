#!/usr/bin/env bash
# Run from a release assembled by package_content_filter.py.
set -Eeuo pipefail
bundle=$(cd "$(dirname "$0")/.." && pwd)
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
(cd "$bundle" && sha256sum --quiet -c checksums)
install_panel() {
    local provision
    provision=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/etc/grafana/provisioning"}}{{.Source}}{{end}}{{end}}' "$(box grafana)") || return 1
    [[ -n $provision ]] || { echo 'Grafana provisioning mount unavailable.' >&2; return 1; }
    python3 "$bundle/scripts/install_content_filter_panel.py" "$provision/dashboards/m3-production.json" \
        "$bundle/monitoring/grafana/provisioning/dashboards/m3-production.json"
}
if [[ ${1:-} == --dashboard-only && $# == 1 ]]; then install_panel; exit; fi
[[ $# == 0 ]] || { echo 'Usage: deploy_content_filter.sh [--dashboard-only]' >&2; exit 2; }
primary=$(curl -fsS --max-time 5 http://127.0.0.1:8082/health/routing | python3 -c '
import json,sys
r=json.load(sys.stdin)
if r.get("experiment") or r["secondary_percent"] or r["primary"] not in ("blue","green"):
    sys.exit("Coordinate the active experiment or split before rolling out.")
print(r["primary"])')
if [[ $primary == blue ]]; then first=api-green; second=api; next=green; else first=api; second=api-green; next=blue; fi
# Protect host-side changes, including colleagues' work on the shared VM.
while read -r before temporary after path; do
    file="/home/production/$path"
    actual=absent
    if [[ -f $file ]]; then actual=$(sed 's/\r$//' "$file" | sha256sum | cut -d' ' -f1); fi
    [[ $actual == "$before" || $actual == "$temporary" || $actual == "$after" ]] || {
        echo "Local changes to $file. Stopped before rollout."; exit 1; }
done < "$bundle/host-manifest"
for svc in "$first" "$second" monitoring; do
    base=$(docker inspect --format '{{.Image}}' "$(box "$svc")")
    original=$(docker inspect --format '{{.Config.Image}}' "$(box "$svc")")
    [[ ${original%:latest} == "$project-$svc" ]] || { echo "Unexpected image $original"; exit 1; }
    dc "$svc" config --quiet
    docker exec "$(box "$first")" python -c '
import os,shutil,sys
free=shutil.disk_usage(os.path.dirname(os.environ["STORAGE_PATH"])).free
headroom=free-int(os.environ["STORAGE_MIN_FREE_BYTES"])
print(f"Headroom above the write cutoff: {headroom/2**30:.2f} GiB")
if headroom < 128*2**20: sys.exit("Too little headroom for a release layer")'
    old="$project-inc68-previous-$svc:$release"
    if ! docker image inspect "$old" >/dev/null 2>&1; then docker tag "$base" "$old"; fi
    docker build --pull=false --build-arg "BASE=$old" -t "$project-inc68-$svc:$release" "$bundle"
done
update() {
    local svc=$1 prior
    prior=$(docker exec "$(box "$svc")" printenv APP_REVISION || true)
    docker tag "$project-inc68-$svc:$release" "$project-$svc:latest"
    APP_REVISION="${prior%%+inc*}+inc68.$release" dc "$svc" up -d --no-deps --no-build --force-recreate "$svc"
}
probe() { docker exec -e PYTHONPATH=/app/src "$(box "$1")" python /app/scripts/probe_content_filter.py "$2" "${@:3}"; }
switch() { dc "$first" run --rm --no-deps -T model-update src/deployment.py switch "$1"; }
update "$first"
probe "$first" http://127.0.0.1:8082
switch "$next"
if ! probe "$first" http://gateway:8082 --gateway; then
    echo 'First public safety check failed. Restoring the previous primary.' >&2
    switch "$primary"
    exit 1
fi
update "$second"
probe "$second" http://127.0.0.1:8082
switch "$primary"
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
