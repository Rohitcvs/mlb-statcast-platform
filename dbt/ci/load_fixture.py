"""Load a small, real sample of Gold (all games on 2026-03-27) into an empty database for CI.

    PYTHONPATH=. python dbt/ci/load_fixture.py

Applies the Phase 1 migrations, so the sample lands in exactly the schema production uses (same columns,
keys and foreign keys), then COPYs the CSVs in. dbt then builds and tests against it in seconds instead of
needing the full season. Safe to rerun: the gold tables are emptied first.
"""

import csv
from pathlib import Path

import psycopg
from psycopg import sql

from pipeline.common import config
from pipeline.load.migrate import migrate

FIXTURES = Path(__file__).resolve().parent / "fixtures"
TABLES = ["dim_player", "dim_game", "fact_pitch"]  # parents first, for the foreign keys


def main() -> None:
    with psycopg.connect(config.postgres_conninfo(), autocommit=True) as conn:
        migrate(conn)
        with conn.transaction(), conn.cursor() as cur:
            cur.execute("TRUNCATE gold.fact_pitch, gold.dim_game, gold.dim_player")
            for table in TABLES:
                path = FIXTURES / f"{table}.csv"
                with path.open(encoding="utf-8", newline="") as f:
                    header = next(csv.reader(f))
                    f.seek(0)
                    copy = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(
                        sql.Identifier("gold", table), sql.SQL(", ").join(map(sql.Identifier, header))
                    )
                    with cur.copy(copy) as writer:
                        writer.write(f.read())
                print(f"loaded {cur.rowcount if cur.rowcount >= 0 else '?'} rows into gold.{table}")
        for table in TABLES:
            count = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("gold", table))).fetchone()[0]
            print(f"gold.{table}: {count} rows")


if __name__ == "__main__":
    main()
