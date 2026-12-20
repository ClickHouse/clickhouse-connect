"""Regression tests for the Nightly workflow step that watches dispatched runs."""

import os
import subprocess
from pathlib import Path

WORKFLOW = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "nightly.yml"

GH_STUB = """#!/bin/bash
state="$STUB_STATE"
case "$1 $2" in
  "run list") echo 0 ;;
  "api --method") echo 12345 ;;
  "run watch")
    if [ "$(cat "$state/completed")" = 1 ]; then exit 0; fi
    failures=$(cat "$state/watch_failures")
    if [ "$failures" -gt 0 ]; then
      echo $((failures - 1)) > "$state/watch_failures"
      echo "failed to get jobs: HTTP 502: Server Error" >&2
      exit 1
    fi
    echo 1 > "$state/completed"
    ;;
  "run view")
    if [ "$(cat "$state/completed")" = 1 ]; then cat "$state/conclusion"; fi
    ;;
  *) echo "unexpected gh arguments: $*" >&2; exit 1 ;;
esac
"""


def nightly_step_script() -> str:
    """Return the bash script of the single run step in nightly.yml."""
    lines = WORKFLOW.read_text().splitlines()
    starts = [index for index, line in enumerate(lines) if line.strip() == "run: |"]
    assert len(starts) == 1, "nightly.yml should have exactly one run step"
    script = []
    for line in lines[starts[0] + 1 :]:
        if line.strip() and not line.startswith("          "):
            break
        script.append(line[10:] if line.strip() else "")
    return "\n".join(script) + "\n"


def run_step(tmp_path, *, watch_failures, conclusion):
    state = tmp_path / "state"
    state.mkdir()
    (state / "watch_failures").write_text(str(watch_failures))
    (state / "completed").write_text("0")
    (state / "conclusion").write_text(conclusion)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    stubs = {
        "gh": GH_STUB,
        "date": "#!/bin/bash\necho 2026-12-20T00:00:00Z\n",
        "sleep": "#!/bin/bash\nexit 0\n",
    }
    for name, content in stubs.items():
        path = bin_dir / name
        path.write_text(content)
        path.chmod(0o755)
    env = dict(
        os.environ,
        PATH=f"{bin_dir}:{os.environ['PATH']}",
        STUB_STATE=str(state),
        GH_REPO="ClickHouse/clickhouse-connect",
        WORKFLOW="binding_ci.yml",
        GITHUB_SERVER_URL="https://github.com",
    )
    return subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", nightly_step_script()],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_a_transient_watch_error_does_not_fail_the_step(tmp_path):
    result = run_step(tmp_path, watch_failures=1, conclusion="success")
    assert result.returncode == 0, result.stdout + result.stderr


def test_a_failed_run_still_fails_the_step(tmp_path):
    result = run_step(tmp_path, watch_failures=0, conclusion="failure")
    assert result.returncode == 1, result.stdout + result.stderr


def test_a_cancelled_run_passes_the_step(tmp_path):
    result = run_step(tmp_path, watch_failures=0, conclusion="cancelled")
    assert result.returncode == 0, result.stdout + result.stderr


def test_a_run_that_never_reports_a_conclusion_fails_the_step(tmp_path):
    result = run_step(tmp_path, watch_failures=10, conclusion="success")
    assert result.returncode == 1, result.stdout + result.stderr
