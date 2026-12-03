"""Completeness and volume checks on Gold, with the MLB schedule as the source of truth.

Completeness asks "is everything there that should be, and nothing that shouldn't?":
    completeness.missing_games      a played game (schedule: Final or Completed Early) has no pitches   ERROR
    completeness.unscheduled_games  Gold has pitches for a game the schedule doesn't list as played     ERROR
    completeness.final_score        the final score rebuilt from Gold's pitches differs from the official
                                    score: pitches are missing from the middle or end of the game       ERROR
Volume asks "is the amount plausible?" (WARN: unusual is not necessarily wrong):
    volume.game_pitches   pitches per inning played outside the range measured on 2025
    volume.day_pitches    a day's pitch total far from (games that day x typical pitches per game)

One result per check per game date (the schedule's official date); the games behind a warning or failure
are listed in `details`.

Thresholds were measured on the 2025 regular season (2,430 games, 184 dates) and validated out of sample on
2026: no 2026 game or day falls outside them (scripts/validation/measure_dq_thresholds.py --season 2025 --apply-to 2026
reproduces both). Tukey's outer fences (Q1 - 3 x IQR, Q3 + 3 x IQR) mark "far out" values without assuming a
bell curve, so every warning is worth a look.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from math import sqrt

from pipeline.common.schedule import ScheduledGame
from pipeline.quality.results import ERROR, FAIL, PASS, WARN, WARNED, CheckResult

# Per game: pitches / innings played. Rain-shortened (6-inning) and extra-inning (13-inning) games are real, so
# raw pitch counts (2025: 175-459) can't be judged without knowing the game's length. Per inning played
# (half-innings / 2; a home team that doesn't bat in the 9th has 17 half-innings) every game is comparable.
# 2025: min 23.0, Q1 30.67, Q3 35.22, max 52.55 -> fences 30.67 - 3 x 4.55 and 35.22 + 3 x 4.55. The one 2025
# game above them is real (SF 9-1 at NYY, called for rain after 5.5 innings); 2026 ranged 23.65-47.76.
PITCHES_PER_INNING_RANGE = (17.0, 48.89)

# Per day: z = (day's pitches - games x median) / (sd x sqrt(games)). Dividing by sqrt(games) makes a 1-game day
# and a 16-game day comparable (the spread of a sum of n games grows with sqrt(n)).
# 2025 per game: median 291 pitches, sd 34.06. Day z: min -2.11, Q1 -0.50, Q3 0.93, max 2.44 -> outer fences.
# 2026 days with these numbers: z from -1.95 to +3.11.
GAME_PITCHES_MEDIAN = 291.0
GAME_PITCHES_SD = 34.06
DAY_Z_RANGE = (-4.8, 5.24)


@dataclass(frozen=True)
class GoldGame:
    """What Gold holds for one game (aggregated from gold.fact_pitch)."""

    game_pk: int
    game_date: date  # earliest game_date of its pitches
    pitches: int
    half_innings: int
    home_final: int | None  # final score rebuilt from the pitches
    away_final: int | None

    @property
    def pitches_per_inning(self) -> float:
        return self.pitches / (self.half_innings / 2) if self.half_innings else 0.0


GOLD_GAMES_SQL = """
SELECT
    game_pk,
    min(game_date) AS game_date,
    count(*) AS pitches,
    count(DISTINCT (inning, inning_topbot)) AS half_innings,
    -- post_bat_score is the batting team's score after the play, so the highest score each team reaches
    -- on any pitch is its final score.
    max(home_score + CASE WHEN inning_topbot = 'Bot' THEN post_bat_score - bat_score ELSE 0 END) AS home_final,
    max(away_score + CASE WHEN inning_topbot = 'Top' THEN post_bat_score - bat_score ELSE 0 END) AS away_final
FROM gold.fact_pitch
WHERE game_date BETWEEN make_date(%(season)s, 1, 1) AND make_date(%(season)s, 12, 31)
GROUP BY game_pk
"""


def fetch_gold_games(conn, season: int) -> list[GoldGame]:
    """One season's games: Gold holds several seasons, and each is checked against its own schedule."""
    return [GoldGame(*row) for row in conn.execute(GOLD_GAMES_SQL, {"season": season}).fetchall()]


def _result(name, subject, severity, status, observed, expected, details) -> CheckResult:
    return CheckResult(name, "gold", subject, severity, status, observed, expected, details)


def check_gold(scheduled: list[ScheduledGame], gold: list[GoldGame], start: date, end: date) -> list[CheckResult]:
    """Every completeness and volume check for each game date in [start, end]."""
    in_gold = {g.game_pk: g for g in gold}
    scheduled_pks = {g.game_pk for g in scheduled}
    by_date: dict[date, list[ScheduledGame]] = defaultdict(list)
    for game in scheduled:
        if start <= game.official_date <= end:
            by_date[game.official_date].append(game)
    unscheduled_by_date: dict[date, list[GoldGame]] = defaultdict(list)
    for game in gold:
        if game.game_pk not in scheduled_pks and start <= game.game_date <= end:
            unscheduled_by_date[game.game_date].append(game)

    results: list[CheckResult] = []
    for day in sorted(set(by_date) | set(unscheduled_by_date)):
        subject = day.isoformat()
        games = by_date.get(day, [])
        present = [in_gold[g.game_pk] for g in games if g.game_pk in in_gold]
        missing = [g.game_pk for g in games if g.game_pk not in in_gold]
        results.append(
            _result(
                "completeness.missing_games",
                subject,
                ERROR,
                FAIL if missing else PASS,
                f"{len(missing)} of {len(games)} played games have no pitches"
                if missing
                else f"{len(games)} of {len(games)} games",
                "every played game has pitches",
                {"missing_game_pks": missing, "scheduled": len(games)},
            )
        )

        extra = unscheduled_by_date.get(day, [])
        results.append(
            _result(
                "completeness.unscheduled_games",
                subject,
                ERROR,
                FAIL if extra else PASS,
                f"{len(extra)} game(s) not on the schedule: {[g.game_pk for g in extra]}" if extra else "none",
                "only scheduled, played games",
                {"game_pks": [g.game_pk for g in extra], "pitches": {g.game_pk: g.pitches for g in extra}},
            )
        )

        mismatches = {}
        for game in games:
            got = in_gold.get(game.game_pk)
            if got is None or game.home_score is None or game.away_score is None:
                continue
            if (got.away_final, got.home_final) != (game.away_score, game.home_score):
                mismatches[game.game_pk] = {
                    "official": f"{game.away_score}-{game.home_score}",
                    "gold": f"{got.away_final}-{got.home_final}",
                }
        results.append(
            _result(
                "completeness.final_score",
                subject,
                ERROR,
                FAIL if mismatches else PASS,
                f"{len(mismatches)} game(s) end with a different score than the official one"
                if mismatches
                else f"{len(present)} games match",
                "final score rebuilt from Gold = official final score (away-home)",
                {"mismatches": mismatches},
            )
        )

        if not games:
            continue  # nothing scheduled that day: volume has no baseline
        low, high = PITCHES_PER_INNING_RANGE
        odd = {
            g.game_pk: {
                "pitches": g.pitches,
                "innings": g.half_innings / 2,
                "per_inning": round(g.pitches_per_inning, 1),
            }
            for g in present
            if not low <= g.pitches_per_inning <= high
        }
        results.append(
            _result(
                "volume.game_pitches",
                subject,
                WARN,
                WARNED if odd else PASS,
                f"{len(odd)} game(s) outside the range: "
                + ", ".join(f"{pk} ({v['per_inning']}/inning)" for pk, v in odd.items())
                if odd
                else f"{len(present)} games in range",
                f"{low}-{high} pitches per inning played",
                {"outside": odd},
            )
        )

        n = len(games)
        total = sum(g.pitches for g in present)
        expected = n * GAME_PITCHES_MEDIAN
        z = (total - expected) / (GAME_PITCHES_SD * sqrt(n))
        z_low, z_high = DAY_Z_RANGE
        results.append(
            _result(
                "volume.day_pitches",
                subject,
                WARN,
                PASS if z_low <= z <= z_high else WARNED,
                f"{total} pitches in {n} games (z = {z:+.2f}, {total / expected:.0%} of typical)",
                f"z in [{z_low}, {z_high}] around {n} x {GAME_PITCHES_MEDIAN:.0f} = {expected:.0f}",
                {"pitches": total, "games": n, "expected": expected, "z": round(z, 2)},
            )
        )
    return results
