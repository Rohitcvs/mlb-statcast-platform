"""Reconcile the Iceberg table with Gold: pitches per game must match gold.fact_pitch, season by season.

    python -m pipeline.lakehouse.reconcile --season 2025 --season 2026 [--engine duckdb|pyiceberg]

Iceberg is read with DuckDB by default (an engine that shares no code with the PyIceberg writer), or with
PyIceberg. Exits non-zero if any game differs.
"""

import argparse
import logging
from dataclasses import dataclass

import psycopg

from pipeline.common import config

log = logging.getLogger("reconcile")

GOLD_SQL = """
SELECT game_pk, count(*) FROM gold.fact_pitch
WHERE extract(year FROM game_date) = %s GROUP BY game_pk
"""


@dataclass
class SeasonReconciliation:
    season: int
    iceberg_rows: int
    gold_rows: int
    iceberg_games: int
    gold_games: int
    differing: dict[int, tuple[int, int]]  # game_pk -> (iceberg, gold)

    @property
    def ok(self) -> bool:
        return not self.differing and self.iceberg_rows == self.gold_rows


def compare(season: int, iceberg: dict[int, int], gold: dict[int, int]) -> SeasonReconciliation:
    differing = {
        pk: (iceberg.get(pk, 0), gold.get(pk, 0))
        for pk in iceberg.keys() | gold.keys()
        if iceberg.get(pk, 0) != gold.get(pk, 0)
    }
    return SeasonReconciliation(
        season, sum(iceberg.values()), sum(gold.values()), len(iceberg), len(gold), dict(sorted(differing.items()))
    )


def iceberg_counts_duckdb(con, season: int) -> dict[int, int]:
    table = f"lakehouse.{config.ICEBERG_TABLE}"
    rows = con.execute(
        f"SELECT game_pk, count(*) FROM {table} WHERE year(game_date) = ? GROUP BY game_pk", [season]
    ).fetchall()
    return {int(pk): int(n) for pk, n in rows}


def iceberg_counts_pyiceberg(table, season: int) -> dict[int, int]:
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

    window = And(GreaterThanOrEqual("game_date", f"{season}-01-01"), LessThanOrEqual("game_date", f"{season}-12-31"))
    counts = (
        table.scan(row_filter=window, selected_fields=("game_pk",))
        .to_arrow()
        .group_by("game_pk")
        .aggregate([("game_pk", "count")])
    )
    return dict(zip(counts["game_pk"].to_pylist(), counts["game_pk_count"].to_pylist()))


def gold_counts(conn, season: int) -> dict[int, int]:
    return {int(pk): int(n) for pk, n in conn.execute(GOLD_SQL, (season,)).fetchall()}


def main() -> None:
    from pipeline.lakehouse.catalog import duckdb_connection, pitches_table

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--season", type=int, action="append", required=True)
    parser.add_argument("--engine", choices=("duckdb", "pyiceberg"), default="duckdb")
    args = parser.parse_args()

    if args.engine == "duckdb":
        con = duckdb_connection()
        read = lambda season: iceberg_counts_duckdb(con, season)  # noqa: E731
    else:
        table = pitches_table()
        read = lambda season: iceberg_counts_pyiceberg(table, season)  # noqa: E731

    ok = True
    with psycopg.connect(config.postgres_conninfo()) as conn:
        for season in args.season:
            r = compare(season, read(season), gold_counts(conn, season))
            ok &= r.ok
            log.info(
                "%d (%s): Iceberg %d pitches in %d games, Gold %d in %d games; %d games differ%s",
                season,
                args.engine,
                r.iceberg_rows,
                r.iceberg_games,
                r.gold_rows,
                r.gold_games,
                len(r.differing),
                f": {dict(list(r.differing.items())[:10])}" if r.differing else "",
            )
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
