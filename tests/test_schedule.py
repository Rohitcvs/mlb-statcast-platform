from datetime import date

from pipeline.common.schedule import game_dates, played_games, season_dates


def game(pk, day, state="Final", detailed="Final", venue="T-Mobile Park"):
    return {
        "gamePk": pk,
        "gameType": "R",
        "officialDate": day,
        "status": {"abstractGameState": state, "detailedState": detailed},
        "venue": {"name": venue},
    }


SCHEDULE = {
    "dates": [
        {"date": "2026-04-01", "games": [game(1, "2026-04-01"), game(2, "2026-04-01", "Preview", "Postponed")]},
        {"date": "2026-04-02", "games": [game(3, "2026-04-02", "Preview", "Postponed")]},  # rainout-only day
        {"date": "2026-04-03", "games": [game(2, "2026-04-03"), game(4, "2026-04-03", detailed="Completed Early")]},
    ]
}


def test_postponed_listing_is_dropped_and_makeup_date_kept():
    games = {g.game_pk: g for g in played_games(SCHEDULE)}
    assert set(games) == {1, 2, 4}
    assert games[2].official_date == date(2026, 4, 3)


def test_days_with_only_postponed_games_are_skipped():
    assert game_dates(SCHEDULE) == [date(2026, 4, 1), date(2026, 4, 3)]


def test_cancelled_game_is_not_played_even_though_its_abstract_state_is_final():
    # 2026: game 823490 on 2026-09-27 was cancelled, and the API reports abstractGameState "Final" for it.
    schedule = {"dates": [{"date": "2026-09-27", "games": [game(5, "2026-09-27", "Final", "Cancelled")]}]}
    assert played_games(schedule) == []


def test_final_scores_are_read_for_the_completeness_check():
    g = game(6, "2026-04-04")
    g["teams"] = {"home": {"score": 6}, "away": {"score": 5}}
    (played,) = played_games({"dates": [{"date": "2026-04-04", "games": [g]}]})
    assert (played.away_score, played.home_score) == (5, 6)


def test_season_dates_include_games_still_to_come_but_not_postponed_listings():
    schedule = {
        "dates": [
            *SCHEDULE["dates"],
            {"date": "2026-04-04", "games": [game(7, "2026-04-04", "Preview", "Scheduled")]},
        ]
    }
    assert season_dates(schedule) == [date(2026, 4, 1), date(2026, 4, 3), date(2026, 4, 4)]
