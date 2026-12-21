from __future__ import annotations

import os
import re
import subprocess
import textwrap
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW_DIR = REPO_ROOT / ".github" / "workflows"
RETRY = "scripts/docker_retry.sh"
STEP = re.compile(r"^(?P<indent> *)- name: (?P<name>.+)$")
RUN = re.compile(r"^(?P<indent> *)run: (?P<rest>.*)$")
START = re.compile(r"^\s*docker (?:compose\b.*\bup\b|run\b)")
SINGLE_LINE_START = re.compile(rf"(?:{re.escape(RETRY)} )?docker compose(?: -f docker-compose\.yml)? up -d --wait")


def _steps(text: str):
    """Yield (name, body) for each step of a workflow file, without a YAML parser."""
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        match = STEP.match(lines[i])
        if not match:
            i += 1
            continue
        indent = len(match.group("indent"))
        name = match.group("name").strip()
        body = []
        i += 1
        while i < len(lines):
            line = lines[i]
            if line.strip():
                line_indent = len(line) - len(line.lstrip(" "))
                if line_indent < indent or (line_indent == indent and line.lstrip().startswith("- ")):
                    break
            body.append(line)
            i += 1
        yield name, "\n".join(body)


def _run_script(body: str) -> str | None:
    """Return the shell script of a step's run key, inline or as a block."""
    lines = body.splitlines()
    for index, line in enumerate(lines):
        match = RUN.match(line)
        if not match:
            continue
        rest = match.group("rest").strip()
        if rest not in ("|", ">", "|-", ">-"):
            return rest
        indent = len(match.group("indent"))
        block = []
        for later in lines[index + 1 :]:
            if later.strip() and len(later) - len(later.lstrip(" ")) <= indent:
                break
            block.append(later)
        return textwrap.dedent("\n".join(block)).strip("\n")
    return None


def _start_scripts():
    """Yield (workflow, name, script) for every ClickHouse start step."""
    for workflow in sorted(WORKFLOW_DIR.glob("*.yml")):
        for name, body in _steps(workflow.read_text()):
            if not name.startswith("Start ClickHouse"):
                continue
            script = _run_script(body)
            if script is not None:
                yield workflow, name, script


def _single_line_start() -> str:
    for _, _, script in _start_scripts():
        if SINGLE_LINE_START.fullmatch(script.strip()):
            return script
    raise AssertionError("no single-line ClickHouse start step found")


def _docker_stub(tmp_path: Path, failures: int) -> Path:
    """Put a fake docker on PATH that fails the first `failures` calls and records each call."""
    log = tmp_path / "docker.log"
    stub = tmp_path / "docker"
    stub.write_text(
        "#!/usr/bin/env bash\n"
        f'echo "$*" >> "{log}"\n'
        f'if [ "$(wc -l < "{log}")" -le {failures} ]; then\n'
        '  echo "failed to fetch oauth token: unexpected status from POST request to https://auth.docker.io/token: 502 Bad Gateway" >&2\n'
        "  exit 1\n"
        "fi\n"
        "exit 0\n"
    )
    stub.chmod(0o755)
    return log


def _run_step(script: str, tmp_path: Path, **extra_env: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PATH"] = f"{tmp_path}:{env['PATH']}"
    env["DOCKER_RETRY_DELAY"] = "0"
    env.update(extra_env)
    return subprocess.run(
        ["bash", "-e", "-c", script],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_a_transient_registry_error_does_not_fail_the_start_step(tmp_path):
    log = _docker_stub(tmp_path, failures=1)
    result = _run_step(_single_line_start(), tmp_path)
    assert result.returncode == 0, result.stderr
    assert len(log.read_text().splitlines()) == 2


def test_a_registry_error_that_keeps_failing_still_fails_the_start_step(tmp_path):
    log = _docker_stub(tmp_path, failures=99)
    result = _run_step(_single_line_start(), tmp_path, DOCKER_RETRY_ATTEMPTS="3")
    assert result.returncode != 0
    assert len(log.read_text().splitlines()) == 3


@pytest.mark.parametrize("workflow", sorted(WORKFLOW_DIR.glob("*.yml")), ids=lambda path: path.name)
def test_every_clickhouse_start_step_retries(workflow):
    for name, body in _steps(workflow.read_text()):
        if not name.startswith("Start ClickHouse"):
            continue
        script = _run_script(body) or ""
        for line in script.splitlines():
            if START.match(line):
                assert RETRY in line, f"{workflow.name}: {name} starts ClickHouse without a retry"
