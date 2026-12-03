from datetime import date

from common.schedule import game_dates, played_games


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
