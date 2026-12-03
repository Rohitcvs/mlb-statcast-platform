r"""Measure the volume/completeness distributions that quality/gold_checks.py's thresholds come from.

    docker compose run --rm -T --entrypoint python -v ./validation:/app/validation load \
        validation/measure_dq_thresholds.py

Reads Gold and the Bronze schedule; prints the per-game and per-day distributions, Tukey's fences, and how many
real games/days would fall outside them. Re-run at the start of each season and update the constants (and
the README table) if the game changes (e.g. a new pitch-clock rule shortening games).
"""

import json
import statistics
from collections import defaultdict
from math import sqrt

import psycopg

from common import config, storage
from common.schedule import played_games
from quality.gold_checks import fetch_gold_games


def quartiles(values: list[float]) -> tuple[float, float, float]:
    q1, median, q3 = statistics.quantiles(values, n=4, method="inclusive")
    return q1, median, q3


def fences(values: list[float]) -> tuple[float, float, float, float]:
    q1, _, q3 = quartiles(values)
    iqr = q3 - q1
    return q1, q3, q1 - 3 * iqr, q3 + 3 * iqr


def main() -> None:
    client = storage.s3_client()
    schedule = json.loads(
        storage.get_bytes(client, config.BRONZE_BUCKET, f"schedule/season={config.SEASON}/schedule.json")
    )
    games = played_games(schedule)
    with psycopg.connect(config.postgres_conninfo()) as conn:
        gold = {g.game_pk: g for g in fetch_gold_games(conn)}

    played = [gold[g.game_pk] for g in games if g.game_pk in gold]
    pitches = [g.pitches for g in played]
    per_inning = [g.pitches_per_inning for g in played]
    print(f"Played games on the schedule: {len(games)}; with pitches in Gold: {len(played)}")
    print(
        f"Pitches per game: min {min(pitches)}, median {statistics.median(pitches)}, max {max(pitches)}, "
        f"sd {statistics.stdev(pitches):.2f}"
    )
    q1, q3, low, high = fences(per_inning)
    print(f"Pitches per inning played: min {min(per_inning):.2f}, Q1 {q1:.2f}, Q3 {q3:.2f}, max {max(per_inning):.2f}")
    print(
        f"  Tukey outer fences: {low:.2f} - {high:.2f}; real games outside: "
        f"{sum(not low <= v <= high for v in per_inning)}"
    )

    mismatches = [
        g.game_pk
        for g in games
        if g.game_pk in gold
        and (gold[g.game_pk].away_final, gold[g.game_pk].home_final) != (g.away_score, g.home_score)
    ]
    print(f"Final score rebuilt from Gold != official: {len(mismatches)} games {mismatches[:10]}")

    median, sd = statistics.median(pitches), statistics.stdev(pitches)
    by_day: dict = defaultdict(list)
    for g in games:
        by_day[g.official_date].append(gold[g.game_pk].pitches if g.game_pk in gold else 0)
    z = {d: (sum(v) - len(v) * median) / (sd * sqrt(len(v))) for d, v in by_day.items()}
    q1, q3, low, high = fences(list(z.values()))
    print(
        f"Day z-score ({len(z)} days): min {min(z.values()):.2f}, Q1 {q1:.2f}, Q3 {q3:.2f}, max {max(z.values()):.2f}"
    )
    print(
        f"  Tukey outer fences: {low:.2f} - {high:.2f}; real days outside: "
        f"{sum(not low <= v <= high for v in z.values())}"
    )


if __name__ == "__main__":
    main()
