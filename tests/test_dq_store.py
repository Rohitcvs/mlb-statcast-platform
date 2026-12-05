"""dq.check_results, dq.latest and dq.schema_snapshots against a real PostgreSQL (skipped without one).

TEST_DATABASE_URL=postgresql://statcast:statcast@localhost:5432/statcast_test pytest tests/test_dq_store.py
"""

import os
from datetime import datetime, timedelta, timezone

import pytest

from pipeline.load.migrate import migrate
from pipeline.quality.results import CheckResult, new_run_id, previous_statuses, write_results, write_schema_snapshot

psycopg = pytest.importorskip("psycopg")
DSN = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DSN, reason="TEST_DATABASE_URL not set")

T0 = datetime(2026, 4, 2, 9, 0, tzinfo=timezone.utc)


@pytest.fixture
def conn():
    with psycopg.connect(DSN, autocommit=True) as conn:
        for schema in ("gold", "dq", "stream"):  # every schema the migrations create
            conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        conn.execute("DROP TABLE IF EXISTS public.schema_migrations")
        migrate(conn)
        yield conn


def day_volume(status, subject="2026-04-01"):
    return CheckResult("volume.day_pitches", "gold", subject, "warn", status, "4100 pitches", "z in range", {"z": -1})


def test_every_result_is_kept_and_latest_shows_the_newest(conn):
    write_results(conn, [day_volume("warn"), day_volume("pass", "2026-04-02")], new_run_id(), T0)
    write_results(conn, [day_volume("pass")], new_run_id(), T0 + timedelta(days=1))
    assert conn.execute("SELECT count(*) FROM dq.check_results").fetchone()[0] == 3
    latest = dict(conn.execute("SELECT subject, status FROM dq.latest").fetchall())
    assert latest == {"2026-04-01": "pass", "2026-04-02": "pass"}
    details = conn.execute("SELECT details->>'z' FROM dq.check_results LIMIT 1").fetchone()[0]
    assert details == "-1"


def test_previous_statuses_come_from_latest(conn):
    write_results(conn, [day_volume("warn")], new_run_id(), T0)
    assert previous_statuses(conn, [day_volume("warn")]) == {("volume.day_pitches", "2026-04-01"): "warn"}


def test_the_database_rejects_an_unknown_status(conn):
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(
            "INSERT INTO dq.check_results (run_id, run_at, check_name, layer, subject, severity, status) "
            "VALUES (gen_random_uuid(), now(), 'c', 'gold', 's', 'warn', 'meh')"
        )


def test_schema_snapshots_add_a_row_only_when_the_schema_changes(conn):
    schema = {"columns": [{"name": "game_pk", "type": "int"}], "schema_hash": "aaa", "contract_version": "1.0.0"}
    write_schema_snapshot(conn, "2026-04-01", schema)
    write_schema_snapshot(conn, "2026-04-01", schema)  # re-read, same shape
    write_schema_snapshot(conn, "2026-04-01", {**schema, "schema_hash": "bbb"})  # drift
    rows = conn.execute("SELECT schema_hash FROM dq.schema_snapshots ORDER BY schema_hash").fetchall()
    assert rows == [("aaa",), ("bbb",)]
