"""Run metrics (record_run), task callbacks, the schedule sensor's logic and the maintenance helpers.

Pure functions only; the parts that touch Airflow, PostgreSQL or Spark are exercised by the DAG runs
(docs/orchestration.md) and by tests/test_dags.py.
"""

import sys
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from pipeline.lakehouse import maintenance
from pipeline.observability import record_run

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "airflow" / "dags"))
from statcast_common import callbacks, schedule, settings  # noqa: E402

D = date.fromisoformat
PLAYED = [D("2026-09-24"), D("2026-09-25"), D("2026-09-27")]  # 09-26: an off day


# ------------------------------------------------------------------ record_run


def test_run_status_fails_on_failed_or_upstream_failed():
    assert record_run.run_status({"a": "success", "b": "skipped", "c": None}) == ("success", [])
    assert record_run.run_status({"x": "failed", "y": "upstream_failed", "z": "success"}) == ("failed", ["x", "y"])


def test_run_type_is_stored_as_the_plain_name():
    assert record_run.run_type_name("DagRunType.BACKFILL") == "backfill"
    assert record_run.run_type_name("scheduled") == "scheduled"
    assert record_run.run_type_name(None) is None


def test_expected_game_date_is_the_newest_played_date_before_as_of():
    assert record_run.expected_game_date(PLAYED, D("2026-09-28")) == D("2026-09-27")
    assert record_run.expected_game_date(PLAYED, D("2026-09-27")) == D("2026-09-25")  # as_of itself is not due
    assert record_run.expected_game_date(PLAYED, D("2026-03-01")) is None


def test_freshness_lag_counts_game_dates_not_calendar_days():
    as_of = D("2026-09-28")
    assert record_run.freshness_lag(PLAYED, D("2026-09-27"), as_of) == 0
    assert record_run.freshness_lag(PLAYED, D("2026-09-25"), as_of) == 1  # the off day 09-26 is not missing
    assert record_run.freshness_lag(PLAYED, D("2026-09-24"), as_of) == 2
    assert record_run.freshness_lag(PLAYED, None, as_of) == 3


# ------------------------------------------------------------------ callbacks


def context(error=None):
    ti = SimpleNamespace(
        dag_id="statcast_daily",
        run_id="scheduled__2026-09-27",
        task_id="bronze.extract",
        map_index=-1,
        try_number=2,
        start_date=datetime(2026, 9, 28, 10, tzinfo=timezone.utc),
    )
    return {"ti": ti, "dag_run": SimpleNamespace(logical_date=None), "exception": error}


def test_event_row_and_alert_payload_carry_the_task_and_error():
    row = callbacks.event_row(context(ValueError("boom")), "failed", alert_sent=True)
    assert row[:6] == ("statcast_daily", "scheduled__2026-09-27", "bronze.extract", -1, 2, "failed")
    assert row[9] == "ValueError: boom" and row[10] is True
    payload = callbacks.alert_payload(context(ValueError("boom")), "task_failed")
    assert payload["kind"] == "task_failed" and payload["task_id"] == "bronze.extract"
    assert payload["error"] == "ValueError: boom"


def test_no_webhook_url_means_no_alert(monkeypatch):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    assert callbacks.post_webhook({"kind": "x"}) is False


def test_an_unreachable_webhook_never_raises():
    assert callbacks.post_webhook({"kind": "x"}, url="http://127.0.0.1:9/alerts") is False


def test_failure_callback_alerts_and_records(monkeypatch):
    recorded = []
    monkeypatch.setattr(callbacks, "post_webhook", lambda payload: True)
    monkeypatch.setattr(callbacks, "record", lambda ctx, state, alert_sent=False: recorded.append((state, alert_sent)))
    callbacks.on_failure(context(RuntimeError("x")))
    assert recorded == [("failed", True)]


def test_deadline_alert_reads_the_json_context_airflow_passes(monkeypatch):
    sent = []
    monkeypatch.setattr(callbacks, "post_webhook", sent.append)
    dag_run = {"dag_id": "statcast_daily", "dag_run_id": "backfill__2026-09-23T10:00:00+00:00", "queued_at": "x"}
    callbacks.deadline_missed(context={"dag_run": dag_run, "deadline": {"id": "1", "deadline_time": "2026-12-07"}})
    assert sent[0]["kind"] == "deadline_missed"
    assert (sent[0]["dag_id"], sent[0]["run_id"]) == ("statcast_daily", "backfill__2026-09-23T10:00:00+00:00")


def test_record_never_raises_without_airflow_or_a_database():
    callbacks.record(context(), "success")  # logs a warning instead of failing the task


# ------------------------------------------------------------------ settings and the schedule sensor


def test_secrets_go_only_to_the_private_environment(monkeypatch):
    monkeypatch.setenv("STATCAST_POSTGRES_PASSWORD", "s3cret")
    monkeypatch.setenv("STATCAST_POSTGRES_HOST", "postgres")
    assert settings.private_env()["POSTGRES_PASSWORD"] == "s3cret"
    assert "POSTGRES_PASSWORD" not in settings.public_env()
    assert settings.public_env()["POSTGRES_HOST"] == "postgres"


def g(abstract, detailed=""):
    return {"status": {"abstractGameState": abstract, "detailedState": detailed or abstract}}


@pytest.mark.parametrize(
    "games, expected",
    [
        ([g("Final"), g("Final")], (True, 2)),
        ([g("Final"), g("Live", "In Progress")], (False, 1)),
        ([g("Final"), g("Preview", "Postponed")], (True, 1)),  # a postponed game doesn't hold the day up
        ([], (True, 0)),  # off day: nothing to wait for, nothing played
    ],
)
def test_day_status(games, expected):
    assert schedule.day_status({"dates": [{"games": games}]}) == expected


# ------------------------------------------------------------------ maintenance helpers


def test_month_window_and_partition_filter_cover_one_month():
    assert maintenance.month_window(D("2026-04-01")) == (D("2026-04-01"), D("2026-05-01"))
    assert maintenance.month_window(D("2026-12-01")) == (D("2026-12-01"), D("2027-01-01"))
    assert maintenance.partition_filter(D("2026-09-01")) == "game_date >= '2026-09-01' AND game_date < '2026-10-01'"


def test_a_season_is_complete_once_its_last_game_date_has_passed():
    assert not maintenance.season_complete(D("2026-09-27"), D("2026-09-27"))
    assert maintenance.season_complete(D("2026-09-27"), D("2026-09-28"))
