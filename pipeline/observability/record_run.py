"""Record one daily pipeline run's data metrics in ops.pipeline_runs (the statcast_daily DAG's last data task).

    python -m pipeline.observability.record_run --dag-id statcast_daily --run-id <id> --game-date 2026-09-27 \
        --as-of 2026-09-28 --started-at 2026-09-28T10:00:05+00:00 --task-states '{"extract": "success", ...}'

Metrics vs logs: a log line says what happened inside one task, in words, for a person debugging it. A metric
is a number with a timestamp, recorded the same way every run, so runs can be compared, charted and alerted on.
This table holds the metrics: rows per layer for the run's day, freshness, check results, duration and status.

Freshness, counted in GAME DATES like the dq freshness check (an off day or the All-Star break is not stale):
    expected  = the newest scheduled game date before as_of (the run's "today", the end of its data interval)
    newest    = the older of the newest game date in Silver (Iceberg main) and in Gold
    lag       = scheduled game dates after `newest`, up to `expected`
"""

import argparse
import json
import logging
from datetime import date, datetime, timezone

import psycopg

from pipeline.common import config, storage
from pipeline.common.dates import parse_date
from pipeline.common.schedule import game_dates, season_dates

log = logging.getLogger("record_run")
FAILED_STATES = {"failed", "upstream_failed"}


def run_status(task_states: dict[str, str | None]) -> tuple[str, list[str]]:
    """'failed' if any task failed (or could not run because an upstream task failed), else 'success'."""
    failed = sorted(t for t, s in task_states.items() if s in FAILED_STATES)
    return ("failed" if failed else "success"), failed


def run_type_name(raw: str | None) -> str | None:
    """'DagRunType.BACKFILL' (how the enum renders in a template) -> 'backfill'; 'scheduled' stays 'scheduled'."""
    return raw.rsplit(".", 1)[-1].lower() if raw else None


def expected_game_date(played: list[date], as_of: date) -> date | None:
    before = [d for d in played if d < as_of]
    return max(before) if before else None


def freshness_lag(played: list[date], newest: date | None, as_of: date) -> int:
    """Scheduled game dates before as_of that are newer than the newest data we hold."""
    return sum(1 for d in played if d < as_of and (newest is None or d > newest))


def bronze_rows(client, day: date) -> int | None:
    from pipeline.extract.extract_statcast import validate_day_csv

    body = storage.get_bytes(client, config.BRONZE_BUCKET, storage.partition_key("statcast", day, "statcast.csv"))
    return None if body is None else validate_day_csv(body, day)


def iceberg_metrics(day: date) -> tuple[int, date | None, int | None]:
    """(rows for the day on main, newest game_date on main, main's snapshot id)."""
    import pyarrow.compute as pc
    from pyiceberg.expressions import EqualTo

    from pipeline.lakehouse.catalog import pitches_table

    table = pitches_table()
    snapshot = table.current_snapshot()
    if snapshot is None:
        return 0, None, None
    rows = table.scan(row_filter=EqualTo("game_date", day.isoformat()), selected_fields=("game_pk",)).to_arrow()
    dates = table.scan(selected_fields=("game_date",)).to_arrow()["game_date"]
    return rows.num_rows, pc.max(dates).as_py(), snapshot.snapshot_id


def gold_metrics(conn, day: date) -> tuple[int, date | None, int]:
    gold_rows = conn.execute("SELECT count(*) FROM gold.fact_pitch WHERE game_date = %s", (day,)).fetchone()[0]
    newest = conn.execute("SELECT max(game_date) FROM gold.fact_pitch").fetchone()[0]
    tables = [
        r[0]
        for r in conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'marts' AND table_type = 'BASE TABLE'"
        )
    ]
    marts = sum(conn.execute(f'SELECT count(*) FROM marts."{t}"').fetchone()[0] for t in tables)
    return gold_rows, newest, marts


def check_counts(conn, since: datetime | None) -> tuple[str | None, dict[str, int]]:
    """Status counts of the newest dq run since the DAG run started (the quality gate's run)."""
    row = conn.execute(
        "SELECT run_id FROM dq.check_results WHERE run_at >= coalesce(%s, '-infinity'::timestamptz) "
        "ORDER BY run_at DESC LIMIT 1",
        (since,),
    ).fetchone()
    if row is None:
        return None, {}
    counts = dict(
        conn.execute(
            "SELECT status, count(*) FROM dq.check_results WHERE run_id = %s GROUP BY status", (row[0],)
        ).fetchall()
    )
    return str(row[0]), counts


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dag-id", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-type")
    parser.add_argument("--game-date", type=parse_date, required=True)
    parser.add_argument("--as-of", type=parse_date, required=True)
    parser.add_argument("--started-at", type=datetime.fromisoformat)
    parser.add_argument("--task-states", type=json.loads, default={}, help="JSON {task_id: state}")
    args = parser.parse_args()

    client = storage.s3_client()
    schedule = json.loads(
        storage.get_bytes(client, config.BRONZE_BUCKET, f"schedule/season={args.game_date.year}/schedule.json") or b"{}"
    )
    played, calendar = game_dates(schedule), season_dates(schedule)
    status, failed = run_status(args.task_states)
    silver_rows, newest_silver, snapshot_id = iceberg_metrics(args.game_date)
    with psycopg.connect(config.postgres_conninfo(), autocommit=True) as conn:
        gold_rows, newest_gold, marts_rows = gold_metrics(conn, args.game_date)
        # Both layers must hold a day for it to count: the older of the two newest dates.
        newest = min(newest_silver, newest_gold) if newest_silver and newest_gold else None
        dq_run, counts = check_counts(conn, args.started_at)
        row = {
            "dag_id": args.dag_id,
            "run_id": args.run_id,
            "run_type": run_type_name(args.run_type),
            "game_date": args.game_date,
            "as_of": args.as_of,
            "started_at": args.started_at,
            "duration_s": (datetime.now(timezone.utc) - args.started_at).total_seconds() if args.started_at else None,
            "status": status,
            "failed_tasks": failed,
            "bronze_rows": bronze_rows(client, args.game_date),
            "silver_rows": silver_rows,
            "gold_rows": gold_rows,
            "marts_rows": marts_rows,
            "iceberg_snapshot_id": snapshot_id,
            "newest_game_date_silver": newest_silver,
            "newest_game_date_gold": newest_gold,
            "expected_game_date": expected_game_date(played, args.as_of),
            "freshness_lag_game_dates": freshness_lag(played, newest, args.as_of),
            "season_first_game_date": calendar[0] if calendar else None,
            "season_last_game_date": calendar[-1] if calendar else None,
            # NULL, not 0, when this run's gate left no results (it didn't run, or ran before a partial clear)
            "checks_pass": counts.get("pass", 0) if dq_run else None,
            "checks_warn": counts.get("warn", 0) if dq_run else None,
            "checks_fail": counts.get("fail", 0) if dq_run else None,
            "dq_run_id": dq_run,
        }
        cols = list(row)
        conn.execute(
            f"INSERT INTO ops.pipeline_runs ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
            [row[c] for c in cols],
        )
    print(json.dumps(row, default=str), flush=True)


if __name__ == "__main__":
    main()
