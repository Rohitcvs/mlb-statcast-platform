"""Smoke tests for the Streamlit dashboard: every page renders against a real (small) database without an exception,
and what it shows is exactly what the marts hold.

Streamlit's AppTest runs a page script headless, in-process, and exposes the elements it produced (titles,
metrics, dataframes, sliders), so a test can read the page like a user would, without a browser.

Needs the CI fixture database: the one-day Gold sample, `dbt build`, then tests/fixtures/dashboard_seed.sql.
CI's dbt job runs them (.github/workflows/ci.yml); locally:

    DASHBOARD_DATABASE_URL=postgresql://statcast:statcast@localhost:5432/statcast_ci \
        pytest --noconftest tests/test_dashboard.py
"""

import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("streamlit.testing.v1")
psycopg = pytest.importorskip("psycopg")

from streamlit.testing.v1 import AppTest  # noqa: E402

DSN = os.environ.get("DASHBOARD_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DSN, reason="DASHBOARD_DATABASE_URL not set (needs the CI fixture database)")

DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard"
sys.path.insert(0, str(DASHBOARD))  # the page scripts import db, queries and formats from here


def page(name: str, **query_params) -> AppTest:
    import streamlit as st

    st.cache_data.clear()  # each test starts cold, so one test's cached results can't hide another's bug
    at = AppTest.from_file(str(DASHBOARD / "views" / f"{name}.py"), default_timeout=60)
    at.query_params.update(query_params)
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def one(sql: str, params=()):
    with psycopg.connect(DSN) as conn:
        return conn.execute(sql, params).fetchone()


def all_rows(sql: str, params=()):
    with psycopg.connect(DSN) as conn:
        return conn.execute(sql, params).fetchall()


def metric(at: AppTest, label: str) -> str:
    return next(m.value for m in at.metric if m.label == label)


def test_app_registers_all_five_pages():
    at = AppTest.from_file(str(DASHBOARD / "app.py"), default_timeout=60)
    at.run()
    assert not at.exception
    assert (
        at.title[0].value
        == one("SELECT player_name FROM marts.mart_pitcher_season ORDER BY pitches_thrown DESC, player_name")[0]
    )


def test_pitcher_page_shows_the_marts_numbers_and_the_stream_alert():
    pid, name, bf = one(
        "SELECT player_id, player_name, batters_faced FROM marts.mart_pitcher_season ORDER BY pitches_thrown DESC"
    )
    at = page("pitcher", pitcher=str(pid))
    assert at.title[0].value == name
    assert metric(at, "BF") == str(bf)

    arsenal = at.dataframe[0].value
    expected = all_rows(
        "SELECT pitch_type, pitches, usage_pct, avg_velo, whiff_pct, csw_pct FROM marts.mart_pitch_arsenal "
        "WHERE player_id = %s ORDER BY pitches DESC",
        (pid,),
    )
    shown = arsenal[["pitch_type", "pitches", "usage_pct", "avg_velo", "whiff_pct", "csw_pct"]]
    assert [tuple(r) for r in shown.itertuples(index=False)] == [
        (t, n, *(None if v is None else float(v) for v in rest)) for t, n, *rest in expected
    ]

    alerts = at.dataframe[1].value  # the seeded 93.7 mph window, 2.3 mph under the 96.0 baseline
    assert len(alerts) == 1 and alerts["drop_mph"].iloc[0] == pytest.approx(2.3)


def test_hitter_page_shows_the_season_line_and_the_validation_note():
    pid, name, pa = one("SELECT player_id, player_name, pa FROM marts.mart_hitter_season ORDER BY pa DESC")
    at = page("hitter", hitter=str(pid))
    assert at.title[0].value == name
    assert metric(at, "PA ✓") == str(pa)
    assert any("Validated" in md.value for md in at.markdown)


def test_leaderboard_minimum_filters_are_applied_in_sql():
    at = page("leaderboards")
    at.slider(key="min_pa").set_value(0).run()
    assert len(at.dataframe[0].value) == one("SELECT count(*) FROM marts.mart_hitter_season")[0]
    at.slider(key="min_pa").set_value(4).run()
    assert len(at.dataframe[0].value) == one("SELECT count(*) FROM marts.mart_hitter_season WHERE pa >= 4")[0]
    at.slider(key="min_pitches").set_value(0).run()
    assert len(at.dataframe[1].value) == one("SELECT count(*) FROM marts.mart_pitcher_season")[0]


def test_live_page_lists_windows_and_alerts():
    at = page("live")
    assert metric(at, "Windows") == "3"
    assert len(at.dataframe[0].value) == 1  # the alert


def test_health_page_reports_the_last_run():
    at = page("health")
    assert any("success" in s.value and "2026-03-27" in s.value for s in at.success)
    assert metric(at, "Checks pass / warn / fail") == "50 / 0 / 0"
