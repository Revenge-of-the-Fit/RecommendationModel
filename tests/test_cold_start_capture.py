import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


@pytest.mark.parametrize("require_budget,legacy,shared,changed,storage_status,succeeds", [
    (False, True, True, False, 200, True),
    (True, False, True, False, 200, True),
    (True, True, True, False, 200, False),
    (True, False, False, False, 200, False),
    (True, False, True, True, 200, False),
    (False, True, True, False, 503, True),
    (False, True, True, False, 500, False),
])
def test_capture_checks_both_slots_without_contacting_production(
    tmp_path, require_budget, legacy, shared, changed, storage_status, succeeds,
):
    bash = shutil.which("bash")
    if not bash:
        pytest.skip("Bash is required for capture orchestration")
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    script = scripts / "capture_cold_start.sh"
    source = Path(__file__).resolve().parents[1] / "scripts" / script.name
    script.write_text(source.read_text())
    (tmp_path / "src").mkdir()
    (tmp_path / "src/audit_cold_start.py").touch()
    wrapper = tmp_path / "python_stub.py"
    wrapper.write_text('''
import io, json, os, sys
from urllib.parse import urlparse
from urllib.error import HTTPError
import urllib.request

sys.argv = sys.argv[1:]
after = len(sys.argv) > 2
def urlopen(url, timeout):
    path = urlparse(url)
    if path.path.endswith("/routing"):
        value = {"primary": "blue", "secondary_percent": 0}
    elif path.path.endswith("/storage"):
        status = int(os.environ["TEST_STORAGE_STATUS"])
        value = {"healthy": status == 200, "failed": int(status != 200), "rejected": 0}
        if status != 200:
            raise HTTPError(url, status, "storage unhealthy", {}, io.BytesIO(json.dumps(value).encode()))
    else:
        budget = {} if os.environ["TEST_LEGACY"] == "1" and path.port == 8084 else {
            "public_preparation_limit": 4, "public_preparation_window_seconds": 60}
        value = {"ranking": budget, "versions": {"serving":
            "changed" if after and os.environ["TEST_CHANGED"] == "1" else "stable"}}
    response = io.BytesIO(json.dumps(value).encode())
    response.status = 200
    return response
urllib.request.urlopen = urlopen
exec(compile(sys.stdin.read(), "<capture>", "exec"), {"__name__": "__main__"})
''')
    env_file = tmp_path / "test-env.sh"
    env_file.write_text('''
python3() { "$TEST_PY" "$TEST_ROOT/python_stub.py" "$@"; }
docker() {
    if [[ $1 == inspect ]]; then
        if [[ $TEST_SHARED == 0 && $* == *api-green* ]]; then
            echo different-volume
        else
            echo shared-volume
        fi
    elif [[ $1 == exec ]]; then
        cat >/dev/null
        echo '{"counts": {"requests": 10}}'
    else
        return 99
    fi
}
''')
    env = {
        **os.environ, "BASH_ENV": str(env_file), "TEST_ROOT": str(tmp_path),
        "TEST_PY": sys.executable, "TEST_LEGACY": str(int(legacy)),
        "TEST_SHARED": str(int(shared)), "TEST_CHANGED": str(int(changed)),
        "TEST_STORAGE_STATUS": str(storage_status),
    }
    args = [bash, str(script), *(["--require-budget"] if require_budget else [])]
    result = subprocess.run(args, env=env, capture_output=True, text=True, timeout=10)
    if succeeds:
        assert result.returncode == 0, result.stderr
        capture = json.loads(result.stdout)
        assert capture["counts"]["requests"] == 10
        assert capture["deployment"]["shared_event_volume_verified"] is True
        assert capture["deployment"]["slots"]["blue"]["storage_http_status"] == storage_status
    else:
        assert result.returncode != 0
        assert not result.stdout
