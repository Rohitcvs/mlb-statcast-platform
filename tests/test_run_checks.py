"""The final gate: days isolated by the last transform run fail `dq all`."""

from pipeline.quality.results import CheckResult
from pipeline.quality.run_checks import DATA_FAILURE_EXIT, exit_status, isolated_partitions


def test_isolated_days_from_the_last_transform_run_become_failures(s3):
    s3.put_object(
        "silver",
        "_state/last_transform_run.json",
        b'{"dates": ["2026-06-11"], "blocked": ["2026-06-10"], "run_id": "abcdef123456"}',
    )
    s3.put_object(
        "silver",
        "_quarantine/game_date=2026-06-10/contract_violation.json",
        b'{"reason": "schema_drift.missing_required: at_bat_number (renamed to at_bat_num?)"}',
    )
    (result,) = isolated_partitions(s3)
    assert (result.check_name, result.subject, result.status) == ("pipeline.isolated_partition", "2026-06-10", "fail")
    assert result.observed == (
        "isolated by transform run abcdef12: schema_drift.missing_required: at_bat_number (renamed to at_bat_num?)"
    )


def test_a_clean_transform_run_adds_nothing(s3):
    s3.put_object("silver", "_state/last_transform_run.json", b'{"dates": ["2026-06-11"], "blocked": []}')
    assert isolated_partitions(s3) == []
    assert isolated_partitions(type(s3)()) == []  # no transform run yet


def result(status: str, severity: str = "error") -> CheckResult:
    return CheckResult("completeness.missing_games", "gold", "2026-09-21", severity, status, "", "")


def test_a_failed_check_exits_with_the_data_failure_code_not_1():
    # 3, not 1: Airflow's gate fails fast on 3 (the data is wrong) and retries anything else (a crash exits 1)
    assert DATA_FAILURE_EXIT == 3
    assert exit_status([result("pass"), result("fail")]) == 3
    assert exit_status([result("pass"), result("warn", "warn"), result("skip")]) == 0
