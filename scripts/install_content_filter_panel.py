"""Append the release's age-safety panel to a live Grafana dashboard."""
import argparse
import json
import os
import stat
import tempfile
from pathlib import Path

METRIC = "mlip_content_filtered_share"


def panels_in(panels):
    for panel in panels:
        yield panel
        yield from panels_in(panel.get("panels", []))


def shows_metric(panel):
    return any(str(target.get("expr", "")).strip() == METRIC for target in panel.get("targets", []))


def install(live, release, backup_dir):
    live = live.resolve(strict=True)
    original = live.read_bytes()
    dashboard = json.loads(original)
    template = json.loads(release.read_bytes())
    if dashboard.get("uid") != "m3-production" or template.get("uid") != dashboard["uid"]:
        raise ValueError("Expected the m3-production dashboard")
    candidates = [p for p in panels_in(template["panels"]) if shows_metric(p)]
    if len(candidates) != 1:
        raise ValueError("Cannot identify the release's age-safety panel")
    current = list(panels_in(dashboard["panels"]))
    if any(shows_metric(p) for p in current):
        print("Age-safety panel already present.")
        return
    panel = candidates[0]
    panel["id"] = max((p["id"] for p in current if isinstance(p.get("id"), int)), default=0) + 1
    positions = [p["gridPos"] for p in current if "gridPos" in p]
    panel["gridPos"]["y"] = max((pos["y"] + pos["h"] for pos in positions), default=0)
    dashboard["panels"].append(panel)
    updated = (json.dumps(dashboard, ensure_ascii=False, allow_nan=False, indent=2) + "\n").encode()
    backup_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=backup_dir, prefix="m3-production-", suffix=".json", delete=False) as backup:
        backup.write(original)
    print(f"Original dashboard saved at {backup.name}", flush=True)
    metadata = live.stat()
    with tempfile.NamedTemporaryFile(dir=live.parent, prefix=".inc68-", suffix=".tmp", delete=False) as output:
        temp = Path(output.name)
    try:
        temp.write_bytes(updated)
        if hasattr(os, "chown"):
            os.chown(temp, metadata.st_uid, metadata.st_gid)
        temp.chmod(stat.S_IMODE(metadata.st_mode))
        if live.read_bytes() != original:
            raise RuntimeError("Dashboard changed during installation. Retry the dashboard step.")
        os.replace(temp, live)
    finally:
        temp.unlink(missing_ok=True)
    print(f"Added age-safety panel {panel['id']} to {live}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("live", type=Path)
    parser.add_argument("release", type=Path)
    parser.add_argument("--backup-dir", type=Path, default=Path("/var/backups/recommendationmodel"))
    args = parser.parse_args()
    install(args.live, args.release, args.backup_dir)
