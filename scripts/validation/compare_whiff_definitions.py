r"""Decide the swing/whiff definition by data: compare candidate whiff% definitions with Baseball Savant's.

    docker compose run --rm -T --entrypoint python -v ./scripts:/app/scripts transform \
        scripts/validation/compare_whiff_definitions.py

For every pitcher + pitch type with 300+ thrown pitches (Slow Curves counted as Curveballs, as Savant does),
pitch counts by description are read from intermediate.int_pitches, and whiff% (whiffs / swings) is computed
under each candidate definition below.
Each is compared to the whiff_percent column of Savant's 2026 pitch-arsenal leaderboard (one decimal place).
The two questions: do bunt attempts count as swings/whiffs, and is a foul tip a whiff?
"""

import csv
import io
import statistics
from collections import defaultdict

import psycopg

from pipeline.common import config
from pipeline.common.http import Pacer, get, polite_session

URL = (
    "https://baseballsavant.mlb.com/leaderboard/pitch-arsenal-stats"
    f"?type=pitcher&pitchType=&year={config.SEASON}&team=&min=10&csv=true"
)
MIN_PITCHES = 300

# Savant's arsenal leaderboard folds Slow Curves (CS) into Curveballs (CU); the marts keep Statcast's finer types.
# Mapped here only, so pitch counts and whiff% are compared like for like.
SAVANT_PITCH_TYPE = {"CS": "CU"}

SWINGS = {"swinging_strike", "swinging_strike_blocked", "foul", "foul_tip", "hit_into_play"}
PITCHOUT_SWINGS = {"swinging_pitchout", "foul_pitchout"}
BUNT_SWINGS = {"foul_bunt", "missed_bunt", "bunt_foul_tip"}
WHIFFS = {"swinging_strike", "swinging_strike_blocked", "swinging_pitchout"}

CANDIDATES = {
    "A: with bunts, foul tip not a whiff (previous model)": (
        SWINGS | PITCHOUT_SWINGS | BUNT_SWINGS,
        WHIFFS | {"missed_bunt"},
    ),
    "B: without bunts, foul tip not a whiff": (SWINGS | PITCHOUT_SWINGS, WHIFFS),
    "C: with bunts, foul tip is a whiff": (
        SWINGS | PITCHOUT_SWINGS | BUNT_SWINGS,
        WHIFFS | {"missed_bunt", "foul_tip", "bunt_foul_tip"},
    ),
    "D: without bunts, foul tip is a whiff": (SWINGS | PITCHOUT_SWINGS, WHIFFS | {"foul_tip"}),
}

SQL = """
SELECT p.pitcher_id, pl.player_name, p.pitch_type, p.description, count(*) AS n
FROM intermediate.int_pitches p
JOIN staging.stg_players pl ON pl.player_id = p.pitcher_id
WHERE p.is_thrown_pitch
GROUP BY 1, 2, 3, 4
"""


def pct(numerator: int, denominator: int) -> float:
    return round(100 * numerator / denominator, 1) if denominator else float("nan")


def main() -> None:
    body = get(polite_session(), URL, pacer=Pacer(3.0)).content.decode("utf-8-sig")
    savant = {(int(r["player_id"]), r["pitch_type"]): r for r in csv.DictReader(io.StringIO(body))}

    counts: dict[tuple, dict[str, int]] = defaultdict(dict)
    names: dict[int, str] = {}
    with psycopg.connect(config.postgres_conninfo()) as conn:
        for pitcher_id, name, pitch_type, description, n in conn.execute(SQL).fetchall():
            key = (pitcher_id, SAVANT_PITCH_TYPE.get(pitch_type, pitch_type))
            counts[key][description] = counts[key].get(description, 0) + n
            names[pitcher_id] = name

    rows = []
    for key, by_desc in counts.items():
        s = savant.get(key)
        total = sum(by_desc.values())
        if total < MIN_PITCHES or s is None or not s["whiff_percent"]:
            continue
        row = {
            "name": names[key[0]],
            "pitch_type": key[1],
            "pitches": total,
            "savant_pitches": int(s["pitches"]),
            "bunts": sum(by_desc.get(d, 0) for d in BUNT_SWINGS),
            "foul_tips": by_desc.get("foul_tip", 0),
            "savant": float(s["whiff_percent"]),
        }
        for label, (swings, whiffs) in CANDIDATES.items():
            row[label] = pct(sum(by_desc.get(d, 0) for d in whiffs), sum(by_desc.get(d, 0) for d in swings))
        rows.append(row)

    print(f"Pitches compared (pitcher + type, {MIN_PITCHES}+ thrown, listed by Savant): {len(rows)}")
    print(f"Pitch counts identical to Savant's: {sum(r['pitches'] == r['savant_pitches'] for r in rows)}")
    print()
    print("| Definition | Exact match (1 dp) | Mean diff | Mean \\|diff\\| | Max \\|diff\\| |")
    print("|---|---:|---:|---:|---:|")
    for label in CANDIDATES:
        diffs = [r[label] - r["savant"] for r in rows]
        exact = sum(abs(d) < 0.05 for d in diffs)
        print(
            f"| {label} | {exact}/{len(rows)} | {statistics.mean(diffs):+.2f} pp | "
            f"{statistics.mean(abs(d) for d in diffs):.2f} pp | {max(abs(d) for d in diffs):.1f} pp |"
        )

    # Ten pitches where bunt handling matters most (most bunt attempts), under both foul-tip-as-whiff variants.
    c_label, d_label = list(CANDIDATES)[2:]
    print()
    print("| Pitcher | Pitch | Pitches | Bunt attempts | Whiff% with bunts | Whiff% without bunts | Savant |")
    print("|---|---|---:|---:|---:|---:|---:|")
    for r in sorted(rows, key=lambda r: (r["bunts"], r["pitches"]), reverse=True)[:10]:
        print(
            f"| {r['name']} | {r['pitch_type']} | {r['pitches']} | {r['bunts']} | "
            f"{r[c_label]:.1f} | {r[d_label]:.1f} | {r['savant']:.1f} |"
        )


if __name__ == "__main__":
    main()
