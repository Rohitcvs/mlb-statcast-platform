"""Completeness and volume checks with tiny schedules and Gold aggregates."""

from datetime import date

from pipeline.common.schedule import ScheduledGame
from pipeline.quality.gold_checks import GoldGame, check_gold
from pipeline.quality.results import FAIL, PASS, WARNED

D1, D2 = date(2026, 4, 1), date(2026, 4, 2)


def sched(pk, day=D1, home=3, away=2, status="Final"):
    return ScheduledGame(pk, day, "Park", status, home_score=home, away_score=away)


def gold(pk, day=D1, pitches=292, half_innings=18, home=3, away=2):
    return GoldGame(pk, day, pitches, half_innings, home, away)


def results(scheduled, golds, start=D1, end=D2):
    return {(r.check_name, r.subject): r for r in check_gold(scheduled, golds, start, end)}


def test_a_complete_normal_day_passes_everything():
    out = results([sched(1), sched(2)], [gold(1), gold(2, pitches=300)])
    assert {r.status for r in out.values()} == {PASS}
    assert {name for name, _ in out} == {
        "completeness.missing_games",
        "completeness.unscheduled_games",
        "completeness.final_score",
        "volume.game_pitches",
        "volume.day_pitches",
    }


def test_a_played_game_without_pitches_fails():
    r = results([sched(1), sched(2)], [gold(1)])[("completeness.missing_games", "2026-04-01")]
    assert r.status == FAIL and r.details["missing_game_pks"] == [2]


def test_pitches_for_a_game_not_on_the_schedule_fail():
    r = results([sched(1)], [gold(1), gold(99)])[("completeness.unscheduled_games", "2026-04-01")]
    assert r.status == FAIL and r.details["game_pks"] == [99]


def test_a_postponed_or_cancelled_game_is_not_expected():
    # played_games() never returns them, so a cancelled game on the schedule isn't "missing"
    out = results([sched(1)], [gold(1)])
    assert out[("completeness.missing_games", "2026-04-01")].status == PASS


def test_missing_pitches_at_the_end_of_a_game_show_up_in_the_final_score():
    r = results([sched(1, home=5, away=4)], [gold(1, home=5, away=2)])[("completeness.final_score", "2026-04-01")]
    assert r.status == FAIL and r.details["mismatches"][1] == {"official": "4-5", "gold": "2-5"}


def test_rain_shortened_and_extra_inning_games_are_normal_per_inning():
    out = results(
        [sched(1, status="Completed Early"), sched(2)],
        [gold(1, pitches=208, half_innings=11), gold(2, pitches=440, half_innings=26)],
    )
    assert out[("volume.game_pitches", "2026-04-01")].status == PASS


def test_a_game_with_too_few_pitches_per_inning_warns():
    r = results([sched(1)], [gold(1, pitches=120, half_innings=18)])[("volume.game_pitches", "2026-04-01")]
    assert r.status == WARNED and r.details["outside"][1]["per_inning"] == 13.3


def test_losing_most_of_a_day_warns_on_day_volume():
    day = [sched(pk) for pk in range(1, 16)]
    out = results(day, [gold(pk, pitches=88) for pk in range(1, 16)])  # 70% of every game gone
    assert out[("volume.day_pitches", "2026-04-01")].status == WARNED
    assert out[("volume.game_pitches", "2026-04-01")].status == WARNED


def test_one_quiet_single_game_day_is_not_a_volume_warning():
    out = results([sched(1)], [gold(1, pitches=201, half_innings=17)])  # the 2026 minimum
    assert out[("volume.day_pitches", "2026-04-01")].status == PASS
    assert out[("volume.game_pitches", "2026-04-01")].status == PASS


def test_results_are_per_official_date_and_limited_to_the_range():
    out = results([sched(1, D1), sched(2, D2), sched(3, date(2026, 4, 3))], [gold(1), gold(2, D2)])
    assert {subject for _, subject in out} == {"2026-04-01", "2026-04-02"}
