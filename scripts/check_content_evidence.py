"""Verify that a permanent capture actually samples the deployed policy."""
import argparse
import hashlib
import json
import re
from datetime import datetime
from pathlib import Path


def instant(value):
    value = re.sub(r"(\.\d{6})\d+", r"\1", value).replace("Z", "+00:00")
    return datetime.fromisoformat(value)


def check(folder, snapshot, *, slots_only=False):
    expected = "sha256:" + hashlib.sha256(snapshot.read_bytes()).hexdigest()
    versions = set()
    for port in (8083, 8084):
        health = json.loads((folder / f"model-{port}.json").read_bytes())
        policy = health.get("ranking", {}).get("content_policy", {})
        version = health.get("versions", {}).get("serving")
        if (health.get("status") != "ready" or policy.get("id") != "us-age-v1"
                or policy.get("ratings_version") != expected or not version):
            raise ValueError(f"Port {port} has not confirmed the permanent filter and serving version.")
        versions.add(version)
    if slots_only:
        return
    report = json.loads((folder / "safety.json").read_bytes())
    sampled = report["serving_versions"]
    if (not sampled or set(sampled) - versions or report["methods"].get("curated_pg")
            or report["unreadable"] or sum(sampled.values()) != report["statuses"].get("200", 0)):
        raise ValueError("The sample is empty, mixed, or incomplete. Retry after more ordinary traffic.")
    starts = (folder / "slot-starts.txt").read_text().splitlines()
    if len(starts) != 2 or instant(report["first_utc"]) < max(instant(t) for t in starts):
        raise ValueError("The sample starts before both deployed slots were running. Retry after more traffic.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--slots-only", action="store_true")
    args = parser.parse_args()
    try:
        check(args.folder, args.snapshot, slots_only=args.slots_only)
    except (KeyError, OSError, TypeError, ValueError) as exc:
        parser.exit(1, f"Permanent evidence not accepted: {exc}\n")
