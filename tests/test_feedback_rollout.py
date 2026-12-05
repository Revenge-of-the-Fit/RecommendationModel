import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


@pytest.mark.parametrize("image_matches", [True, False])
def test_feedback_resume_verifies_staged_image_and_retries_a_missing_receipt(tmp_path, image_matches):
    bash = "C:/Program Files/Git/bin/bash.exe" if os.name == "nt" else shutil.which("bash")
    if not bash or not Path(bash).is_file():
        pytest.skip("Bash is required for rollout orchestration")

    source = Path(__file__).resolve().parents[1] / "scripts/deploy_feedback_rerank.sh"
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    script = scripts / source.name
    script.write_text(source.read_text().replace("cd /home/production", 'cd "$TEST_ROOT"')
                      .replace('9>"/tmp/', '9>"$TEST_ROOT/'), newline="\n")
    (scripts / "probe_content_filter.py").touch()
    (tmp_path / "serving.patch").touch()
    (tmp_path / "compose.yaml").touch()
    cohort = ["popular"]
    baseline = {"model_version": "model", "serving_version": "before", "cohort": {"movie_ids": cohort}}
    folder = tmp_path / "verification"
    folder.mkdir()
    (folder / "m4-feedback-baseline-2026-12-05.json").write_text(json.dumps(baseline))
    ranking = {"content_policy": {"id": "us-age-v1"}}
    (tmp_path / "before.json").write_text(json.dumps({
        "versions": {"model": "model", "serving": "before"}, "ranking": ranking,
    }))
    policy = {"id": "popularity-feedback-v1", "relative_score_margin": 0.10,
              "cohort_version": "sha256:" + hashlib.sha256(b'["popular"]').hexdigest()}
    (tmp_path / "after.json").write_text(json.dumps({
        "versions": {"model": "model", "serving": "after"},
        "ranking": {**ranking, "feedback_rerank": policy},
    }))
    env_file = tmp_path / "test-env.sh"
    env_file.write_text(r'''
flock() { :; }
python3() { "$TEST_PY" "$@"; }
curl() {
    case "${!#}" in
        */health/routing) echo '{"primary":"green","secondary_percent":0}' ;;
        */health/model) cat "$TEST_ROOT/after.json" ;;
    esac
}
git() { printf 'git %s\n' "$*" >> "$TEST_ROOT/calls"; }
install() { :; }
docker() {
    printf '%s\n' "$*" >> "$TEST_ROOT/calls"
    case "$1 $*" in
        'inspect '*project.config_files*) echo "$TEST_ROOT/compose.yaml" ;;
        'inspect '*) echo "$STAGED_IMAGE" ;;
        'image '*) echo new-api ;;
        'exec '*printenv*) echo "old+feedback.$TEST_REVISION" ;;
        'exec '*python*)
            cat >/dev/null
            if [[ $* != *http://* ]]; then cat "$TEST_ROOT/before.json"; fi ;;
        'compose '*deployment.py\ switch\ blue)
            if [[ ! -e "$TEST_ROOT/attempted" ]]; then
                touch "$TEST_ROOT/attempted"
                echo 'Request log was not persisted within 30 seconds (request=example)' >&2
                return 1
            fi
            echo '{"routing":{"primary":"blue"},"switched_at":"2026-12-05T22:00:00+00:00","public_probes":{"blue":{"served_version":"after"}}}' ;;
        'build '*|'tag '*|'compose '*--force-recreate*) return 99 ;;
    esac
}
''', newline="\n")
    revision = "a" * 40
    env = {**os.environ, "BASH_ENV": env_file.as_posix(), "TEST_ROOT": tmp_path.as_posix(),
           "TEST_PY": sys.executable.replace("\\", "/"), "TEST_REVISION": revision,
           "STAGED_IMAGE": "new-api" if image_matches else "unrelated-api"}
    result = subprocess.run([bash, script.as_posix(), "--resume", "blue", "serving.patch", revision],
                            cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30)
    calls = (tmp_path / "calls").read_text()
    assert "--force-recreate" not in calls and "build " not in calls and "tag " not in calls
    if image_matches:
        assert result.returncode == 0, result.stderr
        assert calls.count("deployment.py switch blue") == 2
        assert json.loads(result.stdout)["serving_version"] == "after"
    else:
        assert result.returncode != 0
        assert "not running the staged feedback release" in result.stderr
        assert "deployment.py switch" not in calls
