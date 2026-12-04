"""Package the committed incident patch for an M3 production VM, without the DB or credentials."""
import argparse
import hashlib
import io
import subprocess
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE = "8df4932"
TEMP = "311cba1"
DASH = "monitoring/grafana/provisioning/dashboards/m3-production.json"


def git(*args):
    return subprocess.check_output(["git", "-C", str(ROOT), *args])


def prior_hash(rev, path):
    if not git("ls-tree", rev, "--", path):
        return "absent"
    return hashlib.sha256(git("show", rev+":"+path)).hexdigest()


def package(dest):
    revision = git("rev-parse", "HEAD").decode().strip()
    changed = git("diff", "--diff-filter=AM", "--name-only", BASE, revision, "--", "src").decode().splitlines()
    if "src/us_content_ratings.csv" not in changed:
        raise SystemExit("Check out the committed permanent filter first")
    runtime = sorted(changed + ["scripts/probe_content_filter.py"])
    extra = [DASH, "scripts/deploy_content_filter.sh", "scripts/capture_content_safety.sh",
             "scripts/install_content_filter_panel.py", "scripts/check_content_evidence.py"]
    files = {p: git("show", revision+":"+p) for p in runtime+extra}
    manifest = [f"{prior_hash(BASE,p)} {prior_hash(TEMP,p)} {hashlib.sha256(files[p]).hexdigest()} {p}" for p in runtime]
    files["host-manifest"] = ("\n".join(manifest)+"\n").encode()
    files["revision"] = (revision+"\n").encode()
    files["Dockerfile"] = (b"ARG BASE\nFROM ${BASE}\nCOPY --chown=10001:10001 src/ /app/src/\n"
                           b"COPY --chown=10001:10001 scripts/probe_content_filter.py /app/scripts/\n")
    files["checksums"] = "".join(hashlib.sha256(data).hexdigest()+"  "+p+"\n" for p,data in files.items()).encode()
    with tarfile.open(dest, "w:gz") as archive:
        for path, data in files.items():
            entry = tarfile.TarInfo("inc68/"+path)
            entry.size = len(data)
            entry.mode = 0o644
            archive.addfile(entry, io.BytesIO(data))
    print(dest, hashlib.sha256(dest.read_bytes()).hexdigest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    package(parser.parse_args().output)
