"""The final gate: days isolated by the last transform run fail `dq all`."""

from pipeline.quality.run_checks import isolated_partitions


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
