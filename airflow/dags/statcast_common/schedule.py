"""Is a game date finished? Used by the daily DAG's sensor before it extracts that day."""

SCHEDULE_URL = "https://statsapi.mlb.com/api/v1/schedule?sportId=1&gameType=R&date={day}"
USER_AGENT = "statcast-batch-loader/0.1 (educational data pipeline; airflow sensor)"
NOT_PLAYED = ("Postponed", "Cancelled")


def day_status(schedule: dict) -> tuple[bool, int]:
    """(every regular-season game of the day is over, number of games played).

    Postponed and cancelled games count as over (they will not produce pitches today); the sensor waits only
    while a game is scheduled, in progress or not yet final.
    """
    played, waiting = 0, 0
    for day in schedule.get("dates", []):
        for game in day.get("games", []):
            status = game.get("status", {})
            if status.get("detailedState", "").startswith(NOT_PLAYED):
                continue
            if status.get("abstractGameState") == "Final":
                played += 1
            else:
                waiting += 1
    return waiting == 0, played
