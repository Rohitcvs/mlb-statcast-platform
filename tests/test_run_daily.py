"""scripts/run_daily.sh: steps in order, skip after the first failure, dq all always runs, exit code = the verdict.

A fake `docker` on PATH records each call and fails the step named in FAIL_ON, so no stack is needed.
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "run_daily.sh"
BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(
    not BASH or os.name == "nt", reason="needs a POSIX bash (runs in CI and in the Linux container)"
)

FAKE_DOCKER = """#!/bin/sh
# called as: docker compose run --rm -T <service> [args...]
shift 4
echo "$*" >> "$CALLS"
[ -n "$FAIL_ON" ] && [ "$1" = "$FAIL_ON" ] && exit 3
exit 0
"""


def run(tmp_path: Path, fail_on: str = "", *args: str) -> tuple[int, list[str]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text(FAKE_DOCKER)
    docker.chmod(0o755)
    calls = tmp_path / "calls.txt"
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "CALLS": str(calls), "FAIL_ON": fail_on}
    proc = subprocess.run([BASH, str(SCRIPT), *args], env=env, capture_output=True, text=True)
    return proc.returncode, calls.read_text().splitlines() if calls.exists() else []


def test_all_steps_succeed(tmp_path):
    code, calls = run(tmp_path)
    assert calls == ["extract", "transform", "wap", "load", "dbt build", "dq all"]
    assert code == 0


def test_extract_arguments_are_passed_through(tmp_path):
    _, calls = run(tmp_path, "", "--start-date", "2026-06-01", "--end-date", "2026-06-03")
    assert calls[0] == "extract --start-date 2026-06-01 --end-date 2026-06-03"
    assert calls[1] == "transform"


def test_a_failed_step_skips_the_rest_but_dq_still_runs(tmp_path):
    code, calls = run(tmp_path, "transform")
    assert calls == ["extract", "transform", "dq all"]
    assert code == 1


def test_a_failed_audit_keeps_gold_unloaded_and_runs_the_gate(tmp_path):
    code, calls = run(tmp_path, "wap")
    assert calls == ["extract", "transform", "wap", "dq all"]
    assert code == 1


def test_failed_extract_still_runs_the_gate(tmp_path):
    code, calls = run(tmp_path, "extract")
    assert calls == ["extract", "dq all"]
    assert code == 1


def test_an_error_found_by_dq_fails_the_run(tmp_path):
    code, calls = run(tmp_path, "dq")
    assert calls == ["extract", "transform", "wap", "load", "dbt build", "dq all"]
    assert code == 1
