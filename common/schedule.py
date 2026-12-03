"""Turn the MLB Stats API schedule response into the facts the pipeline needs."""

from dataclasses import dataclass
from datetime import date

SCHEDULE_URL = "https://statsapi.mlb.com/api/v1/schedule?sportId=1&season={season}&gameType=R"

# The API marks postponed and cancelled games with abstractGameState "Final" too (2026: 28 postponed listings
# and 1 cancelled game, 823490 on 2026-09-27), so the detailed state decides whether a game was played.
NOT_PLAYED = ("Postponed", "Cancelled")


@dataclass(frozen=True)
class ScheduledGame:
    game_pk: int
    official_date: date
    venue: str | None
    status: str
    home_score: int | None = None  # official final score, used to check that Gold has the whole game
    away_score: int | None = None


def _not_played(game: dict) -> bool:
    return game["status"].get("detailedState", "").startswith(NOT_PLAYED)


def played_games(schedule: dict) -> list[ScheduledGame]:
    """Regular-season games that were actually played.

    A postponed game appears twice: once on its original date (status Postponed) and again on its make-up
    date. Keeping only finished games (abstractGameState == Final, which includes 'Completed Early') that
    were not postponed or cancelled drops the postponed listing and keeps the real one.
    """
    games: dict[int, ScheduledGame] = {}
    for day in schedule.get("dates", []):
        for game in day.get("games", []):
            if game.get("gameType") != "R" or game["status"].get("abstractGameState") != "Final":
                continue
            if _not_played(game):
                continue
            teams = game.get("teams", {})
            games[game["gamePk"]] = ScheduledGame(
                game_pk=game["gamePk"],
                official_date=date.fromisoformat(game.get("officialDate", day["date"])),
                venue=game.get("venue", {}).get("name"),
                status=game["status"].get("detailedState", "Final"),
                home_score=teams.get("home", {}).get("score"),
                away_score=teams.get("away", {}).get("score"),
            )
    return sorted(games.values(), key=lambda g: (g.official_date, g.game_pk))


def game_dates(schedule: dict) -> list[date]:
    """Sorted dates with at least one played regular-season game."""
    return sorted({g.official_date for g in played_games(schedule)})


def season_dates(schedule: dict) -> list[date]:
    """Every date with a regular-season game on the calendar, played or still to come (not postponed/cancelled).

    Freshness needs the future too: in season, 'which game dates should we already have?' depends on it.
    """
    return sorted(
        {
            date.fromisoformat(game.get("officialDate", day["date"]))
            for day in schedule.get("dates", [])
            for game in day.get("games", [])
            if game.get("gameType") == "R" and not _not_played(game)
        }
    )
