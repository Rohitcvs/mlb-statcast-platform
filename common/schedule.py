"""Turn the MLB Stats API schedule response into the facts the pipeline needs."""

from dataclasses import dataclass
from datetime import date

SCHEDULE_URL = "https://statsapi.mlb.com/api/v1/schedule?sportId=1&season={season}&gameType=R"


@dataclass(frozen=True)
class ScheduledGame:
    game_pk: int
    official_date: date
    venue: str | None
    status: str


def played_games(schedule: dict) -> list[ScheduledGame]:
    """Regular-season games that were actually played.

    A postponed game appears twice: once on its original date (status Postponed) and again on its
    make-up date. Keeping only abstractGameState == Final (which includes 'Completed Early') drops
    the postponed listing and keeps the real one.
    """
    games: dict[int, ScheduledGame] = {}
    for day in schedule.get("dates", []):
        for game in day.get("games", []):
            if game.get("gameType") != "R" or game["status"].get("abstractGameState") != "Final":
                continue
            games[game["gamePk"]] = ScheduledGame(
                game_pk=game["gamePk"],
                official_date=date.fromisoformat(game.get("officialDate", day["date"])),
                venue=game.get("venue", {}).get("name"),
                status=game["status"].get("detailedState", "Final"),
            )
    return sorted(games.values(), key=lambda g: (g.official_date, g.game_pk))


def game_dates(schedule: dict) -> list[date]:
    """Sorted dates with at least one played regular-season game."""
    return sorted({g.official_date for g in played_games(schedule)})
