"""Load Silver pitch days into the Iceberg table silver.pitches (created on first use).

    python -m pipeline.lakehouse.load_iceberg --season 2025
    python -m pipeline.lakehouse.load_iceberg --start-date 2026-03-26 --end-date 2026-09-26
    python -m pipeline.lakehouse.load_iceberg --start-date 2026-09-27 --end-date 2026-09-27 --branch audit

Each game date is one commit: an overwrite of exactly that day (game_date = d), so a rerun replaces the day
instead of duplicating it. The writer is PyIceberg (Arrow in, Parquet out, no JVM): Silver is already one Arrow-
friendly Parquet file per day, so Spark would add a JVM and 1-2 GB of memory to copy it. Spark is used where it
is needed: SQL procedures for maintenance, fast-forward, and partition DDL (pipeline/lakehouse/demo.py).
"""

import argparse
import logging
import re
import time
import warnings
from datetime import date

from pipeline.common import config, storage
from pipeline.common.dates import parse_date
from pipeline.lakehouse.catalog import iceberg_catalog
from pipeline.lakehouse.table import create_table, write_day
from pipeline.load.load_postgres import read_silver_day

log = logging.getLogger("load_iceberg")
# PyIceberg warns when an overwrite's delete matches nothing, i.e. on every first load of a day.
warnings.filterwarnings("ignore", message="Delete operation did not match any records")
_DAY = re.compile(r"statcast/game_date=(\d{4}-\d{2}-\d{2})/statcast\.parquet$")


def silver_days(client, start: date, end: date) -> list[date]:
    """Game dates in [start, end] that have a Silver file."""
    days = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=config.SILVER_BUCKET, Prefix="statcast/"):
        for obj in page.get("Contents", []):
            m = _DAY.search(obj["Key"])
            if m and start <= (d := date.fromisoformat(m.group(1))) <= end:
                days.append(d)
    return sorted(days)


def load_days(table, client, days: list[date], branch: str = "main") -> int:
    total = 0
    for day in days:
        df = read_silver_day(client, day)
        if df is None:
            continue
        started = time.monotonic()
        write_day(table, day, df, branch=branch)
        total += len(df)
        log.info(
            "%s: %d pitches -> %s@%s (%.1fs)", day, len(df), config.ICEBERG_TABLE, branch, time.monotonic() - started
        )
    return total


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--season", type=int)
    parser.add_argument("--start-date", type=parse_date)
    parser.add_argument("--end-date", type=parse_date)
    parser.add_argument("--branch", default="main", help="write to this branch (created from main if missing)")
    parser.add_argument("--tag", help="after loading, tag the branch's current snapshot with this name")
    args = parser.parse_args()
    if args.season:
        start, end = date(args.season, 1, 1), date(args.season, 12, 31)
    elif args.start_date and args.end_date:
        start, end = args.start_date, args.end_date
    else:
        raise SystemExit("Pass --season, or both --start-date and --end-date")

    table = create_table(iceberg_catalog(), config.ICEBERG_TABLE)
    if args.branch != "main" and table.metadata.refs.get(args.branch) is None:
        table.manage_snapshots().create_branch(table.current_snapshot().snapshot_id, args.branch).commit()
        log.info("created branch %s at snapshot %s", args.branch, table.current_snapshot().snapshot_id)

    client = storage.s3_client()
    days = silver_days(client, start, end)
    total = load_days(table, client, days, branch=args.branch)
    table.refresh()
    snapshot = table.snapshot_by_name(args.branch)
    if args.tag:
        table.manage_snapshots().create_tag(snapshot.snapshot_id, args.tag).commit()
    log.info(
        "loaded %d days, %d pitches; %s is at snapshot %s%s",
        len(days),
        total,
        args.branch,
        snapshot.snapshot_id if snapshot else None,
        f", tagged {args.tag}" if args.tag else "",
    )


if __name__ == "__main__":
    main()
