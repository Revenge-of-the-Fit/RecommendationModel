"""Exercise the VM resume path against fake Compose containers and an isolated release."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


@pytest.mark.parametrize("failure", ["", "receipt", "unrelated"])
def test_resume_reuses_green_and_requires_the_normal_switch_receipt(tmp_path, failure):
    bash = "C:/Program Files/Git/bin/bash.exe" if os.name == "nt" else shutil.which("bash")
    if not bash or not Path(bash).is_file():
        pytest.skip("Bash is required for rollout orchestration")
    script = Path(__file__).resolve().parents[1] / "scripts/deploy_content_filter.sh"
    # The real deployer operates on the production directory under the project lock.
    (tmp_path / "run.sh").write_text(script.read_text().replace("cd /home/production", 'cd "$TEST_ROOT"')
                                     .replace('9>"/tmp/', '9>"$TEST_ROOT/'), newline="\n")
    revision = b"a"*40+b"\n"
    (tmp_path/"revision").write_bytes(revision)
    (tmp_path/"checksums").write_text(hashlib.sha256(revision).hexdigest()+"  revision\n", newline="\n")
    (tmp_path/"host-manifest").touch()
    (tmp_path/"compose.yaml").touch()
    env_file = tmp_path/"test-env.sh"
    env_file.write_text(r'''
flock() { :; }
python3() {
    if [[ $1 == */install_content_filter_panel.py ]]; then return 0; fi
    "$TEST_PY" "$@"
}
curl() {
    case "${!#}" in
        */health/routing) echo '{"primary":"blue","secondary_percent":0}';;
        */metrics) echo 'mlip_content_filtered_share 0.05';;
        *) echo '{}';;
    esac
}
docker() {
    printf '%s\n' "$*" >> "$TEST_ROOT/calls"
    local last=${!#} svc
    case "$1" in
      build) return 99;;
      image)
        svc=${last#recommendationmodel-inc68-}; svc=${svc%:*}
        if [[ $svc == previous-* ]]; then echo "old-${svc#previous-}"; else echo "new-$svc"; fi;;
      inspect)
        svc=${last#recommendationmodel-}; svc=${svc%-1}
        case "$*" in
          *project.config_files*) echo "$TEST_ROOT/compose.yaml";;
          *Config.Image*) echo "recommendationmodel-$svc";;
          *Mounts*) echo "$TEST_ROOT";;
          *) if [[ -f "$TEST_ROOT/running-$svc" ]]; then cat "$TEST_ROOT/running-$svc"
             elif [[ $svc == api-green ]]; then echo new-api-green
             elif [[ $svc == api && $FAILURE == unrelated ]]; then echo other-image
             else echo "old-$svc"; fi;;
        esac;;
      compose)
        if [[ "$*" == *"deployment.py switch green" && $FAILURE == receipt ]]; then
            echo 'Request log was not persisted within 30 seconds (request=12937036ffd04756ae4e75f1362518e4)' >&2
            return 1
        fi
        if [[ "$*" == *"--force-recreate"* ]]; then echo "new-$last" > "$TEST_ROOT/running-$last"; fi;;
    esac
    return 0
}
''', newline="\n")
    env = {**os.environ, "BASH_ENV": env_file.as_posix(), "TEST_ROOT": tmp_path.as_posix(),
           "TEST_PY": sys.executable.replace("\\", "/"), "FAILURE": failure}
    result = subprocess.run([bash, "run.sh", "--resume", ".", "blue"], cwd=tmp_path, env=env,
                            capture_output=True, text=True, timeout=30)
    assert (tmp_path/"calls").exists(), result.stderr
    calls = (tmp_path/"calls").read_text()
    assert not any(s.startswith("build ") for s in calls.splitlines())
    assert "--force-recreate api-green" not in calls
    if failure:
        assert result.returncode != 0
        assert "--force-recreate" not in calls
        if failure == "receipt":
            assert "deployment.py switch green" in calls
            assert "model-update -c" in calls and "api-green-1 python -c" in calls
        else:
            assert "unrelated api image" in result.stderr
    else:
        assert result.returncode == 0, result.stderr
        assert calls.index("deployment.py switch green") < calls.index("--force-recreate api\n")
        assert calls.index("--force-recreate api\n") < calls.index("deployment.py switch blue")
        assert calls.index("deployment.py switch blue") < calls.index("--force-recreate monitoring")
