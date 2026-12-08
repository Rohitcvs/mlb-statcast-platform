"""Season-aware freshness: what 'stale' means depends on the calendar."""

from datetime import date, timedelta

import pytest

from pipeline.quality.freshness import check_freshness, load_expected, missed_game_dates, season_state, watermark_result
from pipeline.quality.results import FAIL, PASS, SKIP, WARNED, CheckResult

# A tiny season: games Apr 1-10, an All-Star-style break Apr 11-14, games Apr 15-20.
SEASON = [date(2026, 4, d) for d in range(1, 11)] + [date(2026, 4, d) for d in range(15, 21)]


@pytest.mark.parametrize(
    ("as_of", "state"),
    [
        (date(2026, 3, 1), "preseason"),
        (date(2026, 4, 1), "preseason"),  # opening day: nothing could be loaded yet
        (date(2026, 4, 2), "in_season"),
        (date(2026, 4, 12), "in_season"),  # the break is still the season
        (date(2026, 4, 23), "in_season"),  # 3 grace days after the last game catch a missed final run
        (date(2026, 4, 24), "offseason"),
        (date(2026, 12, 2), "offseason"),
    ],
)
def test_season_state(as_of, state):
    assert season_state(as_of, SEASON) == state


def test_missed_dates_count_game_dates_not_calendar_days():
    # Watermark at the last game before the break; four days later nothing is missing.
    assert missed_game_dates(date(2026, 4, 10), date(2026, 4, 15), SEASON) == []
    assert missed_game_dates(date(2026, 4, 10), date(2026, 4, 17), SEASON) == [date(2026, 4, 15), date(2026, 4, 16)]


@pytest.mark.parametrize(("watermark_day", "expected"), [(5, PASS), (4, PASS), (3, WARNED), (2, FAIL), (None, FAIL)])
def test_watermark_thresholds(watermark_day, expected):
    # Morning of Apr 6, before the daily run: Apr 5 not extracted yet is normal.
    watermark = date(2026, 4, watermark_day) if watermark_day else None
    assert watermark_result(watermark, date(2026, 4, 6), SEASON).status == expected


def test_offseason_skips_every_freshness_check_with_a_clear_reason():
    called = []
    out = check_freshness(date(2026, 12, 2), SEASON, date(2026, 4, 1), run_dbt=lambda: called.append(1))
    assert not called  # dbt isn't even run
    assert {r.status for r in out} == {SKIP}
    assert {r.observed for r in out} == {"offseason, not checked"}
    assert {(r.check_name, r.subject) for r in out} == {
        ("freshness.watermark", "statcast"),
        ("freshness.gold_load", "gold.fact_pitch"),
        ("freshness.gold_load", "gold.dim_game"),
    }


def test_in_season_with_an_old_watermark_fails():
    def fake_dbt():
        return [CheckResult("freshness.gold_load", "gold", "gold.fact_pitch", "error", "fail", "200 h old")]

    out = check_freshness(date(2026, 4, 18), SEASON, date(2026, 4, 5), run_dbt=fake_dbt)
    statuses = {(r.check_name, r.subject): r.status for r in out}
    assert statuses[("freshness.watermark", "statcast")] == FAIL
    assert statuses[("freshness.gold_load", "gold.fact_pitch")] == FAIL


def test_during_a_break_the_clock_based_dbt_check_is_skipped():
    expected, latest = load_expected(date(2026, 4, 14), SEASON)
    assert not expected and latest == date(2026, 4, 10)
    out = check_freshness(date(2026, 4, 14), SEASON, date(2026, 4, 10), run_dbt=lambda: pytest.fail("dbt ran"))
    statuses = {(r.check_name, r.subject): r.status for r in out}
    assert statuses[("freshness.watermark", "statcast")] == PASS
    assert statuses[("freshness.gold_load", "gold.fact_pitch")] == SKIP


def test_the_day_after_games_runs_dbt():
    assert load_expected(date(2026, 4, 16), SEASON) == (True, date(2026, 4, 15))
    assert load_expected(date(2026, 4, 15) + timedelta(days=2), SEASON)[0]


def test_a_backfill_judged_as_of_a_past_date_skips_the_clock_based_check_but_counts_game_dates():
    out = check_freshness(
        date(2026, 4, 16), SEASON, date(2026, 4, 15), run_dbt=lambda: pytest.fail("dbt ran"), today=date(2026, 12, 7)
    )
    statuses = {(r.check_name, r.subject): r.status for r in out}
    assert statuses[("freshness.watermark", "statcast")] == PASS
    assert statuses[("freshness.gold_load", "gold.fact_pitch")] == SKIP
    assert statuses[("freshness.gold_load", "gold.dim_game")] == SKIP
