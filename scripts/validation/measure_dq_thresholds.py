r"""Measure volume thresholds on one season and test them out of sample on another.

    docker compose run --rm -T --entrypoint python -v ./scripts:/app/scripts load \
        scripts/validation/measure_dq_thresholds.py --season 2025 --apply-to 2026

1. Measure (--season): per-game pitches per inning played and the per-day z-score, Tukey's outer fences
   (Q1 - 3 x IQR, Q3 + 3 x IQR), plus final-score reconciliation, from Gold and that season's schedule.
2. Apply (--apply-to): count and list every game and day of the other season outside those ranges, so each
   one can be investigated: real baseball, or a data problem?

The constants in pipeline/quality/gold_checks.py come from step 1 on 2025; re-run before each new season.
"""

import argparse
import json
import statistics
from collections import defaultdict
from dataclasses import dataclass
from math import sqrt

import psycopg

from pipeline.common import config, storage
from pipeline.common.schedule import ScheduledGame, played_games
from pipeline.quality.gold_checks import GoldGame, fetch_gold_games


@dataclass
class Season:
    year: int
    schedule: list[ScheduledGame]
    gold: dict[int, GoldGame]

    @property
    def played(self) -> list[GoldGame]:
        return [self.gold[g.game_pk] for g in self.schedule if g.game_pk in self.gold]

    def day_totals(self) -> dict:
        by_day: dict = defaultdict(list)
        for g in self.schedule:
            by_day[g.official_date].append(self.gold[g.game_pk].pitches if g.game_pk in self.gold else 0)
        return by_day


@dataclass
class Thresholds:
    per_inning: tuple[float, float]
    median: float
    sd: float
    day_z: tuple[float, float]


def load_season(conn, client, year: int) -> Season:
    body = storage.get_bytes(client, config.BRONZE_BUCKET, f"schedule/season={year}/schedule.json")
    return Season(year, played_games(json.loads(body)), {g.game_pk: g for g in fetch_gold_games(conn, year)})


def fences(values: list[float]) -> tuple[float, float, float, float]:
    q1, _, q3 = statistics.quantiles(values, n=4, method="inclusive")
    iqr = q3 - q1
    return q1, q3, q1 - 3 * iqr, q3 + 3 * iqr


def z_scores(season: Season, median: float, sd: float) -> dict:
    return {d: (sum(v) - len(v) * median) / (sd * sqrt(len(v))) for d, v in season.day_totals().items()}


def measure(season: Season) -> Thresholds:
    played = season.played
    pitches = [g.pitches for g in played]
    per_inning = [g.pitches_per_inning for g in played]
    print(f"== Measured on {season.year}: {len(season.schedule)} played games, {len(played)} with pitches in Gold")
    median, sd = statistics.median(pitches), statistics.stdev(pitches)
    print(f"Pitches per game: min {min(pitches)}, median {median}, max {max(pitches)}, sd {sd:.2f}")
    q1, q3, low, high = fences(per_inning)
    print(f"Pitches per inning played: min {min(per_inning):.2f}, Q1 {q1:.2f}, Q3 {q3:.2f}, max {max(per_inning):.2f}")
    print(
        f"  Tukey outer fences: {low:.2f} - {high:.2f}; {season.year} games outside: "
        f"{sum(not low <= v <= high for v in per_inning)}"
    )
    mismatches = [
        g.game_pk
        for g in season.schedule
        if g.game_pk in season.gold
        and (season.gold[g.game_pk].away_final, season.gold[g.game_pk].home_final) != (g.away_score, g.home_score)
    ]
    print(f"Final score rebuilt from Gold != official: {len(mismatches)} games {mismatches[:10]}")
    z = z_scores(season, median, sd)
    zq1, zq3, zlow, zhigh = fences(list(z.values()))
    print(
        f"Day z-score ({len(z)} days): min {min(z.values()):.2f}, Q1 {zq1:.2f}, Q3 {zq3:.2f}, max {max(z.values()):.2f}"
    )
    print(
        f"  Tukey outer fences: {zlow:.2f} - {zhigh:.2f}; {season.year} days outside: "
        f"{sum(not zlow <= v <= zhigh for v in z.values())}"
    )
    return Thresholds((round(low, 2), round(high, 2)), median, round(sd, 2), (round(zlow, 2), round(zhigh, 2)))


def apply(season: Season, t: Thresholds) -> None:
    low, high = t.per_inning
    games = {g.game_pk: g for g in season.schedule}
    odd = sorted((g for g in season.played if not low <= g.pitches_per_inning <= high), key=lambda g: g.game_date)
    print(f"\n== {season.year} checked with these thresholds")
    print(f"Games outside {low}-{high} pitches per inning: {len(odd)} of {len(season.played)}")
    for g in odd:
        s = games[g.game_pk]
        print(
            f"  {g.game_date} game {g.game_pk}: {g.pitches} pitches, {g.half_innings / 2} innings, "
            f"{g.pitches_per_inning:.1f}/inning, final {g.away_final}-{g.home_final} ({s.status})"
        )
    z = z_scores(season, t.median, t.sd)
    zlow, zhigh = t.day_z
    odd_days = {d: v for d, v in sorted(z.items()) if not zlow <= v <= zhigh}
    print(f"Days outside z {zlow} to {zhigh}: {len(odd_days)} of {len(z)}")
    totals = season.day_totals()
    for d, v in odd_days.items():
        print(f"  {d}: {sum(totals[d])} pitches in {len(totals[d])} games, z = {v:+.2f}")
    print(
        f"Highest/lowest {season.year} values: per inning {max(g.pitches_per_inning for g in season.played):.2f} / "
        f"{min(g.pitches_per_inning for g in season.played):.2f}; day z {max(z.values()):+.2f} / {min(z.values()):+.2f}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--season", type=int, default=2025, help="season to measure the thresholds on")
    parser.add_argument("--apply-to", type=int, help="season to check with them (out of sample)")
    args = parser.parse_args()
    client = storage.s3_client()
    with psycopg.connect(config.postgres_conninfo()) as conn:
        thresholds = measure(load_season(conn, client, args.season))
        print(
            f"\nConstants for pipeline/quality/gold_checks.py: PITCHES_PER_INNING_RANGE = {thresholds.per_inning}, "
            f"GAME_PITCHES_MEDIAN = {thresholds.median}, GAME_PITCHES_SD = {thresholds.sd}, "
            f"DAY_Z_RANGE = {thresholds.day_z}"
        )
        if args.apply_to:
            apply(load_season(conn, client, args.apply_to), thresholds)


if __name__ == "__main__":
    main()
