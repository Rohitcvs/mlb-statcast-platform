"""scripts/backfill.sh: validates the game-date range and always runs one day at a time with a clean conf.

A fake `docker` on PATH records the command instead of running Airflow, as in test_run_daily.py.
"""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "backfill.sh"
BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(
    not BASH or os.name == "nt", reason="needs a POSIX bash (runs in CI and in the Linux container)"
)

FAKE_DOCKER = """#!/bin/sh
printf '%s\\n' "$@" > "$CALLS"
"""


def run(tmp_path: Path, *args: str) -> tuple[int, list[str], str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    docker = bin_dir / "docker"
    docker.write_text(FAKE_DOCKER)
    docker.chmod(0o755)
    calls = tmp_path / "calls.txt"
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "CALLS": str(calls)}
    proc = subprocess.run([BASH, str(SCRIPT), *args], env=env, capture_output=True, text=True)
    return proc.returncode, calls.read_text().splitlines() if calls.exists() else [], proc.stderr


def value(argv: list[str], flag: str) -> str:
    return argv[argv.index(flag) + 1]


def test_a_range_becomes_one_sequential_backfill_with_a_clean_conf(tmp_path):
    code, argv, _ = run(tmp_path, "2026-09-21", "2026-09-27")
    assert code == 0
    assert argv[:6] == ["compose", "exec", "-T", "airflow-scheduler", "airflow", "backfill"]
    assert value(argv, "--dag-id") == "statcast_daily"
    assert value(argv, "--max-active-runs") == "1"
    assert value(argv, "--reprocess-behavior") == "completed"
    assert value(argv, "--from-date") == "2026-09-21T00:00:00+00:00"
    assert value(argv, "--to-date") == "2026-09-27T23:59:59+00:00"  # covers END's 10:00 logical date
    assert value(argv, "--dag-run-conf") == '{"fail_extract_attempts": 0, "inject_bad_load": false}'


def test_extra_arguments_pass_through_and_a_given_conf_replaces_the_default(tmp_path):
    code, argv, _ = run(
        tmp_path, "2026-09-26", "2026-09-26", "--dag-run-conf", '{"inject_bad_load": true}', "--dry-run"
    )
    assert code == 0
    assert argv.count("--dag-run-conf") == 1
    assert value(argv, "--dag-run-conf") == '{"inject_bad_load": true}'
    assert argv[-1] == "--dry-run"


@pytest.mark.parametrize(
    "args, message",
    [
        (["2026-09-21"], "usage"),
        (["2026-9-21", "2026-09-27"], "not a valid"),
        (["2026-02-30", "2026-03-01"], "not a valid"),
        (["2026-09-27", "2026-09-21"], "is after"),
        (["2026-09-21", "2999-01-01"], "not in the past"),
        (["2024-01-01", "2026-09-27"], "longer than 400 days"),
    ],
)
def test_bad_ranges_are_refused_before_anything_runs(tmp_path, args, message):
    code, argv, stderr = run(tmp_path, *args)
    assert code == 2
    assert argv == []  # docker never called
    assert message in stderr.lower() or message == "usage"
