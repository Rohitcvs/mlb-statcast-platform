"""Reconcile the Iceberg table with Gold: pitches per game must match gold.fact_pitch, season by season.

    python -m pipeline.lakehouse.reconcile --season 2025 --season 2026 [--engine duckdb|pyiceberg]
    python -m pipeline.lakehouse.reconcile --season 2026 --start-date 2026-04-01 --end-date 2026-04-30 \
        --engine pyiceberg

Iceberg is read with DuckDB by default (an engine that shares no code with the PyIceberg writer), or with
PyIceberg (the only engine for ICEBERG_CATALOG=glue here). --start-date/--end-date narrow the comparison to a date
window inside the season, for a table that holds only part of it. Exits non-zero if any game differs.
"""

import argparse
import logging
from dataclasses import dataclass
from datetime import date

import psycopg

from pipeline.common import config
from pipeline.common.dates import parse_date

log = logging.getLogger("reconcile")

GOLD_SQL = """
SELECT game_pk, count(*) FROM gold.fact_pitch
WHERE game_date BETWEEN %s AND %s GROUP BY game_pk
"""


def window(season: int, start: date | None = None, end: date | None = None) -> tuple[date, date]:
    """The season, or the part of it between start and end."""
    first, last = date(season, 1, 1), date(season, 12, 31)
    return max(first, start or first), min(last, end or last)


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


def iceberg_counts_duckdb(con, season: int, start: date | None = None, end: date | None = None) -> dict[int, int]:
    table = f"lakehouse.{config.ICEBERG_TABLE}"
    rows = con.execute(
        f"SELECT game_pk, count(*) FROM {table} WHERE game_date BETWEEN ? AND ? GROUP BY game_pk",
        list(window(season, start, end)),
    ).fetchall()
    return {int(pk): int(n) for pk, n in rows}


def iceberg_counts_pyiceberg(table, season: int, start: date | None = None, end: date | None = None) -> dict[int, int]:
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

    first, last = window(season, start, end)
    row_filter = And(GreaterThanOrEqual("game_date", first.isoformat()), LessThanOrEqual("game_date", last.isoformat()))
    counts = (
        table.scan(row_filter=row_filter, selected_fields=("game_pk",))
        .to_arrow()
        .group_by("game_pk")
        .aggregate([("game_pk", "count")])
    )
    return dict(zip(counts["game_pk"].to_pylist(), counts["game_pk_count"].to_pylist()))


def gold_counts(conn, season: int, start: date | None = None, end: date | None = None) -> dict[int, int]:
    return {int(pk): int(n) for pk, n in conn.execute(GOLD_SQL, window(season, start, end)).fetchall()}


def main() -> None:
    from pipeline.lakehouse.catalog import duckdb_connection, pitches_table

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--season", type=int, action="append", required=True)
    parser.add_argument("--engine", choices=("duckdb", "pyiceberg"), default="duckdb")
    parser.add_argument("--start-date", type=parse_date, help="only compare game dates from here (default: season)")
    parser.add_argument("--end-date", type=parse_date, help="only compare game dates up to here")
    args = parser.parse_args()
    span = (args.start_date, args.end_date)

    if args.engine == "duckdb":
        con = duckdb_connection()
        read = lambda season: iceberg_counts_duckdb(con, season, *span)  # noqa: E731
    else:
        table = pitches_table()
        read = lambda season: iceberg_counts_pyiceberg(table, season, *span)  # noqa: E731

    ok = True
    with psycopg.connect(config.postgres_conninfo()) as conn:
        for season in args.season:
            r = compare(season, read(season), gold_counts(conn, season, *span))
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
