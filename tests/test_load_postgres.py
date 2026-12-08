"""Integration tests against a real, throwaway PostgreSQL (a service container in CI).

Set TEST_DATABASE_URL to run them locally, e.g.
    TEST_DATABASE_URL=postgresql://statcast:statcast@localhost:5432/statcast_test pytest
They are skipped when it isn't set, so the default `pytest` run needs no database.
"""

import os
import shutil
from datetime import date

import pytest

from pipeline.load.load_postgres import game_rows, load_day, table_counts, upsert_sql
from pipeline.load.migrate import SQL_DIR, migrate
from pipeline.transform.build_silver import build_silver
from tests.conftest import raw_rows

psycopg = pytest.importorskip("psycopg")
DSN = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DSN, reason="TEST_DATABASE_URL not set")

DAY = date(2026, 4, 1)


@pytest.fixture
def conn():
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS gold CASCADE")
        conn.execute("DROP SCHEMA IF EXISTS dq CASCADE")
        conn.execute("DROP SCHEMA IF EXISTS stream CASCADE")
        conn.execute("DROP SCHEMA IF EXISTS ops CASCADE")
        conn.execute("DROP TABLE IF EXISTS public.schema_migrations")
        migrate(conn)
        with conn.cursor() as cur:
            cur.executemany(
                upsert_sql("gold.dim_player", ["player_id", "full_name"], ["player_id"]),
                [(111, "Pitcher One"), (222, "Batter Two"), (333, "Batter Three")],
            )
        yield conn


def silver(*overrides):
    day = build_silver(raw_rows(*overrides))
    assert day.quarantine.empty
    return day.valid


def load(conn, day_df):
    return load_day(conn, DAY, day_df, game_rows(day_df, {823001: "T-Mobile Park"}, {}))


THREE_PITCHES = ({}, {"pitch_number": "2", "release_speed": "96.0"}, {"at_bat_number": "2", "batter": "333"})


def test_migrations_are_recorded_and_not_reapplied(conn):
    assert migrate(conn) == []
    versions = [r[0] for r in conn.execute("SELECT version FROM public.schema_migrations ORDER BY 1")]
    assert versions == ["001", "002", "003", "004", "005", "006", "007", "008", "009", "010"]


def test_edited_migration_is_detected(conn, tmp_path):
    for path in SQL_DIR.glob("0*.sql"):
        shutil.copy(path, tmp_path / path.name)
    (tmp_path / "001_create_gold.sql").write_text("-- edited\n")
    with pytest.raises(RuntimeError, match="changed after it was applied"):
        migrate(conn, tmp_path)


def test_reloading_the_same_day_is_idempotent(conn):
    first = load(conn, silver(*THREE_PITCHES))
    counts = table_counts(conn)
    second = load(conn, silver(*THREE_PITCHES))

    assert first == {"rows": 3, "inserted": 3, "updated": 0, "deleted": 0}
    assert second == {"rows": 3, "inserted": 0, "updated": 0, "deleted": 0}  # nothing rewritten
    assert table_counts(conn) == counts == {"fact_pitch": 3, "dim_player": 3, "dim_game": 1}


def test_corrected_values_update_in_place(conn):
    load(conn, silver(*THREE_PITCHES))
    corrected = silver({}, {"pitch_number": "2", "release_speed": "97.5", "pitch_type": "SI"}, THREE_PITCHES[2])
    stats = load(conn, corrected)

    assert stats == {"rows": 3, "inserted": 0, "updated": 1, "deleted": 0}
    row = conn.execute(
        "SELECT release_speed, pitch_type FROM gold.fact_pitch WHERE at_bat_number = 1 AND pitch_number = 2"
    ).fetchone()
    assert row == (pytest.approx(97.5), "SI")


def test_pitches_that_disappear_from_silver_are_removed(conn):
    load(conn, silver(*THREE_PITCHES))
    stats = load(conn, silver(*THREE_PITCHES[:2]))
    assert stats["deleted"] == 1
    assert table_counts(conn)["fact_pitch"] == 2


def test_dim_game_gets_venue_from_schedule(conn):
    load(conn, silver(*THREE_PITCHES))
    assert conn.execute("SELECT game_date, home_team, away_team, venue FROM gold.dim_game").fetchone() == (
        DAY,
        "SEA",
        "NYY",
        "T-Mobile Park",
    )


def test_warning_flags_reach_gold_and_update_on_reload(conn):
    load(conn, silver({}, {"pitch_number": "2", "release_speed": "33.0", "pitch_type": "EP"}))
    flags = dict(conn.execute("SELECT pitch_number, qc_flags FROM gold.fact_pitch").fetchall())
    assert flags == {1: [], 2: ["slow_pitch"]}  # the slow pitch is kept, not quarantined

    # A correction that also changes the spin adds a flag: the row is updated, not duplicated.
    stats = load(conn, silver({}, {"pitch_number": "2", "release_speed": "33.0", "release_spin_rate": "250"}))
    assert stats["updated"] == 1 and table_counts(conn)["fact_pitch"] == 2
    row = conn.execute("SELECT qc_flags FROM gold.fact_pitch WHERE pitch_number = 2").fetchone()
    assert row == (["slow_pitch", "unusual_spin"],)


def test_automatic_pitches_are_flagged_by_the_database_and_follow_corrections(conn):
    auto = {"description": "automatic_ball", "pitch_type": "", "release_speed": "", "type": "B"}
    strike = {
        "pitch_number": "2",
        "description": "automatic_strike",
        "pitch_type": "",
        "release_speed": "",
        "type": "S",
    }
    load(conn, silver(auto, strike, {"pitch_number": "3"}))
    flags = dict(conn.execute("SELECT pitch_number, is_automatic_pitch FROM gold.fact_pitch").fetchall())
    assert flags == {1: True, 2: True, 3: False}  # kept in Gold (as in Savant), flagged

    # The flag is generated from description, so a corrected row can't keep a stale flag.
    load(conn, silver(auto, {**strike, "description": "called_strike"}, {"pitch_number": "3"}))
    row = conn.execute("SELECT is_automatic_pitch FROM gold.fact_pitch WHERE pitch_number = 2").fetchone()
    assert row == (False,)


def test_gold_checks_read_one_season_at_a_time(conn):
    """Gold holds 2025 (out-of-sample validation) next to 2026; each season is checked against its own schedule."""
    from pipeline.quality.gold_checks import fetch_gold_games

    load(conn, silver(*THREE_PITCHES))  # 2026-04-01, game 823001
    old = silver({"game_pk": "776001", "game_date": "2025-04-01"})
    load_day(conn, date(2025, 4, 1), old, game_rows(old, {}, {}))
    assert [g.game_pk for g in fetch_gold_games(conn, 2026)] == [823001]
    assert [g.game_pk for g in fetch_gold_games(conn, 2025)] == [776001]
    (g,) = fetch_gold_games(conn, 2026)
    assert (g.pitches, g.half_innings) == (3, 1)
