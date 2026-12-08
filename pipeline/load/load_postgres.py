"""Load: Silver -> Gold star schema in PostgreSQL (idempotent upserts).

    python -m pipeline.load.load_postgres                                        # dates from the last transform run
    python -m pipeline.load.load_postgres --start-date 2026-03-25 --end-date 2026-03-31
    python -m pipeline.load.load_postgres --source silver ...                    # read the staging Parquet instead

Since Phase 6 the Silver of record is the Iceberg table silver.pitches: Gold is loaded from its main branch,
which only holds days that passed write-audit-publish. The transform's Parquet files are the staging input
to that publish step.

Per game date, in one transaction:
    1. COPY the day's Silver rows into a temporary staging table (fast bulk path)
    2. upsert dim_game, then fact_pitch with INSERT ... ON CONFLICT DO UPDATE
    3. delete that date's fact rows that are no longer in Silver (pitch removed or now quarantined)
Players are added to dim_player first; names come from the MLB Stats API, and dim_player itself is the
cache: only ids not already in the table are fetched, so each player is requested once.
Every date that has valid Silver is loaded (transform leaves isolated days out of its manifest). Gold holds
several seasons side by side; each date uses its own season's schedule for venues and official dates.
"""

import argparse
import io
import json
import logging
from collections.abc import Iterable
from datetime import date

import numpy as np
import pandas as pd
import psycopg
from psycopg import sql

from pipeline.common import config, storage
from pipeline.common.dates import date_range, parse_date
from pipeline.common.http import Pacer, get, polite_session
from pipeline.common.schedule import played_games
from pipeline.load.migrate import migrate

log = logging.getLogger("load")

PEOPLE_URL = "https://statsapi.mlb.com/api/v1/people?personIds={ids}"
PEOPLE_BATCH = 100

# Silver column -> Gold column (Gold uses friendlier names for a few Statcast fields)
FACT_COLUMNS: dict[str, str] = {
    "game_pk": "game_pk",
    "at_bat_number": "at_bat_number",
    "pitch_number": "pitch_number",
    "game_date": "game_date",
    "pitcher": "pitcher",
    "batter": "batter",
    "fielder_2": "catcher",
    "p_throws": "p_throws",
    "stand": "stand",
    "inning": "inning",
    "inning_topbot": "inning_topbot",
    "outs_when_up": "outs_when_up",
    "balls": "balls",
    "strikes": "strikes",
    "home_score": "home_score",
    "away_score": "away_score",
    "bat_score": "bat_score",
    "post_bat_score": "post_bat_score",
    "on_1b": "on_1b",
    "on_2b": "on_2b",
    "on_3b": "on_3b",
    "pitch_type": "pitch_type",
    "pitch_name": "pitch_name",
    "release_speed": "release_speed",
    "effective_speed": "effective_speed",
    "release_spin_rate": "release_spin_rate",
    "spin_axis": "spin_axis",
    "release_extension": "release_extension",
    "release_pos_x": "release_pos_x",
    "release_pos_z": "release_pos_z",
    "pfx_x": "pfx_x",
    "pfx_z": "pfx_z",
    "plate_x": "plate_x",
    "plate_z": "plate_z",
    "sz_top": "sz_top",
    "sz_bot": "sz_bot",
    "zone": "zone",
    "type": "pitch_result_type",
    "description": "description",
    "events": "events",
    "bb_type": "bb_type",
    "launch_speed": "launch_speed",
    "launch_angle": "launch_angle",
    "launch_speed_angle": "launch_speed_angle",
    "hit_distance_sc": "hit_distance",
    "estimated_ba_using_speedangle": "xba",
    "estimated_woba_using_speedangle": "xwoba",
    "woba_value": "woba_value",
    "woba_denom": "woba_denom",
    "babip_value": "babip_value",
    "iso_value": "iso_value",
    "delta_run_exp": "delta_run_exp",
    "qc_flags": "qc_flags",  # WARN data-quality rules this pitch tripped (text[]; migration 003)
}
FACT_KEY = ["game_pk", "at_bat_number", "pitch_number"]
GAME_COLUMNS = ["game_pk", "game_date", "home_team", "away_team", "venue"]
PLAYER_COLUMNS = ["player_id", "full_name", "throws", "bats", "primary_position"]


def upsert_sql(
    table: str, columns: list[str], key: list[str], source: str | None = None, touch: str | None = "updated_at"
) -> sql.Composed:
    """INSERT ... ON CONFLICT (key) DO UPDATE that only rewrites rows whose values actually changed.

    - New key            -> inserted.
    - Existing, changed  -> updated (a Statcast correction).
    - Existing, the same -> skipped by the WHERE clause, so a rerun writes nothing and creates no dead tuples.
    RETURNING (xmax = 0) is true for inserted rows and false for updated ones, which lets the loader report both.
    With `source`, rows come from SELECT ... FROM source (a staging table); otherwise from VALUES placeholders.
    """
    if not set(key) <= set(columns):
        raise ValueError("every key column must be in the inserted columns")
    schema, name = table.split(".")
    target = sql.Identifier(schema, name)
    cols = sql.SQL(", ").join(map(sql.Identifier, columns))
    non_key = [c for c in columns if c not in key]
    assignments = [sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in non_key]
    if touch:
        assignments.append(sql.SQL("{c} = now()").format(c=sql.Identifier(touch)))
    if source:
        rows = sql.SQL("SELECT {cols} FROM {src}").format(cols=cols, src=sql.Identifier(source))
    else:
        rows = sql.SQL("VALUES ({})").format(sql.SQL(", ").join(sql.Placeholder() * len(columns)))
    return sql.SQL(
        "INSERT INTO {target} ({cols}) {rows} "
        "ON CONFLICT ({key}) DO UPDATE SET {assignments} "
        "WHERE ({current}) IS DISTINCT FROM ({incoming}) "
        "RETURNING (xmax = 0) AS inserted"
    ).format(
        target=target,
        cols=cols,
        rows=rows,
        key=sql.SQL(", ").join(map(sql.Identifier, key)),
        assignments=sql.SQL(", ").join(assignments),
        current=sql.SQL(", ").join(sql.Identifier(name, c) for c in non_key),
        incoming=sql.SQL(", ").join(sql.SQL("EXCLUDED.{}").format(sql.Identifier(c)) for c in non_key),
    )


def records(df: pd.DataFrame) -> list[tuple]:
    """DataFrame -> tuples with pandas' missing values turned into None (NULL)."""
    clean = df.astype(object).where(df.notna(), None)
    return [tuple(_python(v) for v in row) for row in clean.itertuples(index=False, name=None)]


def _python(value):
    """numpy values -> plain Python values, which psycopg knows how to send (arrays become lists -> text[])."""
    if isinstance(value, np.ndarray):
        return value.tolist()
    return value.item() if hasattr(value, "item") else value


def count_results(cur: psycopg.Cursor) -> tuple[int, int]:
    """(inserted, updated) from an upsert's RETURNING (xmax = 0) rows. Unchanged rows return nothing."""
    flags = [was_insert for (was_insert,) in cur.fetchall()]
    return sum(flags), len(flags) - sum(flags)


# ---------------------------------------------------------------- dimensions


def fetch_players(session, ids: Iterable[int], pacer: Pacer) -> pd.DataFrame:
    ids = sorted(ids)
    found = []
    for i in range(0, len(ids), PEOPLE_BATCH):
        batch = ids[i : i + PEOPLE_BATCH]
        people = get(session, PEOPLE_URL.format(ids=",".join(map(str, batch))), pacer=pacer).json()["people"]
        for p in people:
            found.append(
                {
                    "player_id": p["id"],
                    "full_name": p["fullName"],
                    "throws": p.get("pitchHand", {}).get("code"),
                    "bats": p.get("batSide", {}).get("code"),
                    "primary_position": p.get("primaryPosition", {}).get("abbreviation"),
                }
            )
    players = pd.DataFrame(found, columns=PLAYER_COLUMNS)
    unknown = set(ids) - set(players["player_id"])
    if unknown:  # keep the foreign keys satisfiable; a later run's upsert can't fix it, so make it visible
        log.warning("MLB Stats API returned no profile for %s players: %s", len(unknown), sorted(unknown))
        unknown = sorted(unknown)
        stub = pd.DataFrame({"player_id": unknown, "full_name": [f"Unknown player {i}" for i in unknown]})
        players = pd.concat([players, stub.reindex(columns=PLAYER_COLUMNS)], ignore_index=True)
    return players


def ensure_players(conn, session, pacer: Pacer, player_ids: set[int]) -> int:
    """Insert any players not yet in dim_player. Returns how many were fetched."""
    known = {
        row[0]
        for row in conn.execute("SELECT player_id FROM gold.dim_player WHERE player_id = ANY(%s)", (list(player_ids),))
    }
    missing = player_ids - known
    if not missing:
        return 0
    players = fetch_players(session, missing, pacer)
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(upsert_sql("gold.dim_player", PLAYER_COLUMNS, ["player_id"]), records(players))
    return len(missing)


def game_rows(day_df: pd.DataFrame, venues: dict[int, str], schedule_dates: dict[int, date]) -> pd.DataFrame:
    games = day_df.groupby("game_pk", as_index=False).agg(
        game_date=("game_date", "min"), home_team=("home_team", "first"), away_team=("away_team", "first")
    )
    # A suspended game can finish on a later day; the schedule's official date is the canonical one.
    games["game_date"] = [schedule_dates.get(pk, d) for pk, d in zip(games["game_pk"], games["game_date"])]
    games["venue"] = games["game_pk"].map(venues)
    return games[GAME_COLUMNS]


# ---------------------------------------------------------------- facts


def load_day(conn, day: date, day_df: pd.DataFrame, games: pd.DataFrame) -> dict[str, int]:
    gold = day_df[list(FACT_COLUMNS)].rename(columns=FACT_COLUMNS)
    columns = list(gold.columns)
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(upsert_sql("gold.dim_game", GAME_COLUMNS, ["game_pk"]), records(games))

        # INCLUDING GENERATED: generated columns (is_automatic_pitch) are computed in the stage table too.
        cur.execute(
            "CREATE TEMP TABLE stage_pitch (LIKE gold.fact_pitch INCLUDING DEFAULTS INCLUDING GENERATED) ON COMMIT DROP"
        )
        copy = sql.SQL("COPY stage_pitch ({}) FROM STDIN").format(sql.SQL(", ").join(map(sql.Identifier, columns)))
        with cur.copy(copy) as writer:
            for row in records(gold):
                writer.write_row(row)

        cur.execute(upsert_sql("gold.fact_pitch", columns, FACT_KEY, source="stage_pitch", touch="loaded_at"))
        inserted, updated = count_results(cur)

        cur.execute(
            """
            DELETE FROM gold.fact_pitch f
            WHERE f.game_date = %s
              AND NOT EXISTS (
                  SELECT 1 FROM stage_pitch s
                  WHERE (s.game_pk, s.at_bat_number, s.pitch_number) = (f.game_pk, f.at_bat_number, f.pitch_number)
              )
            """,
            (day,),
        )
        deleted = cur.rowcount
    return {"rows": len(gold), "inserted": inserted, "updated": updated, "deleted": deleted}


def read_silver_day(client, day: date) -> pd.DataFrame | None:
    body = storage.get_bytes(client, config.SILVER_BUCKET, storage.partition_key("statcast", day, "statcast.parquet"))
    return None if body is None else pd.read_parquet(io.BytesIO(body))


def dates_to_load(client, start: date | None, end: date | None) -> list[date]:
    if start and end:
        return date_range(start, end)
    if start or end:
        raise SystemExit("Pass both --start-date and --end-date, or neither")
    manifest = storage.get_json(client, config.SILVER_BUCKET, "_state/last_transform_run.json")
    if manifest is None:
        raise SystemExit("No transform run found in Silver; run transform first or pass a date range")
    return [parse_date(d) for d in manifest["dates"]]


def table_counts(conn) -> dict[str, int]:
    return {
        t: conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("gold", t))).fetchone()[0]
        for t in ("fact_pitch", "dim_player", "dim_game")
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-date", type=parse_date)
    parser.add_argument("--end-date", type=parse_date)
    parser.add_argument(
        "--source",
        choices=("iceberg", "silver"),
        default="iceberg",
        help="iceberg: main of the Silver table of record (default); silver: the transform's staging Parquet",
    )
    args = parser.parse_args()

    client = storage.s3_client()
    if args.source == "iceberg":
        from pipeline.lakehouse.catalog import pitches_table
        from pipeline.lakehouse.table import read_day

        table = pitches_table()
        read = lambda day: read_day(table, day)  # noqa: E731
    else:
        read = lambda day: read_silver_day(client, day)  # noqa: E731
    days = dates_to_load(client, args.start_date, args.end_date)
    schedule = []
    for season in sorted({d.year for d in days}):
        body = storage.get_bytes(client, config.BRONZE_BUCKET, f"schedule/season={season}/schedule.json")
        schedule += played_games(json.loads(body)) if body else []
    venues = {g.game_pk: g.venue for g in schedule}
    schedule_dates = {g.game_pk: g.official_date for g in schedule}

    session, pacer = polite_session(), Pacer(1.0)
    totals = {"rows": 0, "inserted": 0, "updated": 0, "deleted": 0, "players_fetched": 0}
    # autocommit: each `with conn.transaction()` block below is then a real, independent transaction
    # (one per game date), instead of a savepoint inside one giant implicit transaction.
    with psycopg.connect(config.postgres_conninfo(), autocommit=True) as conn:
        migrate(conn)
        for day in days:
            day_df = read(day)
            if day_df is None:
                continue
            player_ids = {int(p) for p in pd.concat([day_df["pitcher"], day_df["batter"]]).unique()}
            fetched = ensure_players(conn, session, pacer, player_ids)
            stats = load_day(conn, day, day_df, game_rows(day_df, venues, schedule_dates))
            stats["players_fetched"] = fetched
            for k, v in stats.items():
                totals[k] += v
            log.info("Gold %s: %s", day, stats)
        log.info("Gold complete: %s; table counts %s", totals, table_counts(conn))


if __name__ == "__main__":
    main()
