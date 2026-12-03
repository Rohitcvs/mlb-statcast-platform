r"""Compare the dbt marts with Baseball Savant's published leaderboards.

    docker compose run --rm -T --entrypoint python -v ./scripts:/app/scripts transform \
        scripts/validation/compare_savant.py

(Run after `docker compose run --rm dbt build`; the job image has requests and psycopg.)

Fetches two Savant CSV exports (politely, 3 s apart), joins them to marts.mart_hitter_season /
marts.mart_pitcher_season on MLBAM player id, prints side-by-side tables for a few well-known players,
and summarises the differences across every player Savant lists.
"""

import csv
import io
import statistics

import psycopg

from pipeline.common import config
from pipeline.common.http import Pacer, get, polite_session

SEASON = config.SEASON
HITTERS_URL = (
    "https://baseballsavant.mlb.com/leaderboard/expected_statistics"
    f"?type=batter&year={SEASON}&position=&team=&filterType=bip&min=q&csv=true"
)
PITCHERS_URL = (
    "https://baseballsavant.mlb.com/leaderboard/custom"
    f"?year={SEASON}&type=pitcher&filter=&min=q&selections=pa%2Cp_formatted_ip%2Cstrikeout%2Cwalk%2Ck_percent"
    "%2Cbb_percent%2Chome_run%2Cp_hit_by_pitch%2Cxwoba&chart=false&x=pa&y=pa&r=no&chartType=beeswarm"
    "&sort=xwoba&sortDir=asc&csv=true"
)
FEATURED_HITTERS = [660271, 665742, 677951, 663728, 665489]  # Ohtani, Soto, Witt Jr., Raleigh, Guerrero Jr.
FEATURED_PITCHERS = [694973, 554430, 594798, 808967, 519242]  # Skenes, Wheeler, deGrom, Yamamoto, Sale


def fetch_csv(session, pacer, url) -> dict[int, dict]:
    text = get(session, url, pacer=pacer).content.decode("utf-8-sig")
    return {int(row["player_id"]): row for row in csv.DictReader(io.StringIO(text))}


def query(conn, sql) -> dict[int, dict]:
    cur = conn.execute(sql)
    names = [c.name for c in cur.description]
    return {row[0]: dict(zip(names, row)) for row in cur.fetchall()}


def ip_to_outs(ip: str) -> int:
    whole, _, partial = ip.partition(".")
    return int(whole) * 3 + int(partial or 0)


def summarise(label: str, diffs: list[float], unit: str) -> str:
    absolute = [abs(d) for d in diffs]
    return (
        f"{label}: n={len(diffs)} mean diff {statistics.mean(diffs):+.4f}{unit}, "
        f"mean |diff| {statistics.mean(absolute):.4f}{unit}, max |diff| {max(absolute):.4f}{unit}"
    )


def main() -> None:
    session, pacer = polite_session(), Pacer(3.0)
    savant_hitters = fetch_csv(session, pacer, HITTERS_URL)
    savant_pitchers = fetch_csv(session, pacer, PITCHERS_URL)

    with psycopg.connect(config.postgres_conninfo()) as conn:
        ours_h = query(conn, "SELECT player_id, player_name, pa, woba, xwoba FROM marts.mart_hitter_season")
        ours_p = query(
            conn,
            "SELECT player_id, player_name, batters_faced, outs_recorded, ip_display, k_pct, bb_pct, hr "
            "FROM marts.mart_pitcher_season",
        )

    print("| Hitter | PA (ours / Savant) | wOBA ours | wOBA Savant | diff | xwOBA ours | xwOBA Savant | diff |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    for pid in FEATURED_HITTERS:
        o, s = ours_h[pid], savant_hitters[pid]
        print(
            f"| {o['player_name']} | {o['pa']} / {s['pa']} | {o['woba']:.3f} | {float(s['woba']):.3f} | "
            f"{float(o['woba']) - float(s['woba']):+.3f} | {o['xwoba']:.3f} | {float(s['est_woba']):.3f} | "
            f"{float(o['xwoba']) - float(s['est_woba']):+.3f} |"
        )

    print()
    print("| Pitcher | IP (ours / Savant) | K% ours | K% Savant | BB% ours | BB% Savant | HR ours | HR Savant |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    for pid in FEATURED_PITCHERS:
        o, s = ours_p[pid], savant_pitchers[pid]
        print(
            f"| {o['player_name']} | {o['ip_display']} / {s['p_formatted_ip']} | {100 * o['k_pct']:.1f} | "
            f"{float(s['k_percent']):.1f} | {100 * o['bb_pct']:.1f} | {float(s['bb_percent']):.1f} | "
            f"{o['hr']} | {s['home_run']} |"
        )

    common_h = [pid for pid in savant_hitters if pid in ours_h]
    common_p = [pid for pid in savant_pitchers if pid in ours_p]
    print()
    print("All players Savant lists:")
    print(summarise("  hitters PA", [ours_h[p]["pa"] - int(savant_hitters[p]["pa"]) for p in common_h], ""))
    print(
        summarise("  hitters wOBA", [float(ours_h[p]["woba"]) - float(savant_hitters[p]["woba"]) for p in common_h], "")
    )
    print(
        summarise(
            "  hitters xwOBA", [float(ours_h[p]["xwoba"]) - float(savant_hitters[p]["est_woba"]) for p in common_h], ""
        )
    )
    print(
        summarise(
            "  pitchers outs",
            [ours_p[p]["outs_recorded"] - ip_to_outs(savant_pitchers[p]["p_formatted_ip"]) for p in common_p],
            "",
        )
    )
    print(
        summarise(
            "  pitchers K%",
            [100 * float(ours_p[p]["k_pct"]) - float(savant_pitchers[p]["k_percent"]) for p in common_p],
            " pp",
        )
    )
    print(
        summarise(
            "  pitchers BB%",
            [100 * float(ours_p[p]["bb_pct"]) - float(savant_pitchers[p]["bb_percent"]) for p in common_p],
            " pp",
        )
    )
    print(summarise("  pitchers HR", [ours_p[p]["hr"] - int(savant_pitchers[p]["home_run"]) for p in common_p], ""))
    print(
        summarise(
            "  pitchers BF",
            [ours_p[p]["batters_faced"] - int(savant_pitchers[p]["pa"]) for p in common_p],
            "",
        )
    )


if __name__ == "__main__":
    main()
