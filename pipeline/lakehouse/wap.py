"""Write-audit-publish (WAP) with an Iceberg branch: new data becomes visible on main only after it passes the checks.

    python -m pipeline.lakehouse.wap --start-date 2026-09-27 --end-date 2026-09-27
    python -m pipeline.lakehouse.wap        # the days of the last transform run (scripts/run_daily.sh)

0. **Skip unchanged days.** If main already holds exactly the staged rows, nothing is written: a rerun or a
   backfill run twice leaves main on the same snapshot.

1. **Write** the days to a branch (`audit-<start>`), created from main's current snapshot. A branch is a named
   pointer to a snapshot, like a git branch: commits to it don't move main, so readers of main see nothing yet.
2. **Audit** the branch: rebuild each game's totals from the branch's rows (pitches, half-innings, final score)
   and run the Gold completeness and volume checks (pipeline/quality/gold_checks.py) against the schedule.
3. **Publish** only if no ERROR-severity check failed: fast-forward main to the branch's snapshot. That is one
   pointer swap in the catalog, so readers go from "before" to "after" atomically. It is only allowed if main
   is still an ancestor of the branch (nobody committed to main meanwhile); otherwise publishing would drop
   their commit, and it fails instead (re-run the WAP from the new main).

A failed audit leaves main untouched and keeps the branch for inspection; drop it with --drop-failed (its data
files are then removed by the next snapshot expiry).
"""

import argparse
import logging
import os
import warnings
from datetime import date

import pandas as pd
from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, In, LessThanOrEqual

from pipeline.common import config, storage
from pipeline.common.dates import parse_date
from pipeline.common.schedule import ScheduledGame, played_games
from pipeline.lakehouse.catalog import iceberg_catalog
from pipeline.quality.gold_checks import GoldGame, check_gold
from pipeline.quality.results import ERROR, FAIL, CheckResult

log = logging.getLogger("wap")
warnings.filterwarnings("ignore", message="Delete operation did not match any records")
GAME_COLUMNS = [
    "game_pk",
    "game_date",
    "inning",
    "inning_topbot",
    "home_score",
    "away_score",
    "bat_score",
    "post_bat_score",
]


def gold_games(pitches: pd.DataFrame) -> list[GoldGame]:
    """GoldGame per game from pitch rows: the same aggregation as gold_checks.GOLD_GAMES_SQL, in pandas."""
    if pitches.empty:
        return []
    df = pitches.assign(
        half=list(zip(pitches["inning"], pitches["inning_topbot"])),
        home=pitches["home_score"]
        + (pitches["post_bat_score"] - pitches["bat_score"]).where(pitches["inning_topbot"] == "Bot", 0),
        away=pitches["away_score"]
        + (pitches["post_bat_score"] - pitches["bat_score"]).where(pitches["inning_topbot"] == "Top", 0),
    )
    agg = df.groupby("game_pk").agg(
        game_date=("game_date", "min"),
        pitches=("game_pk", "size"),
        half_innings=("half", "nunique"),
        home_final=("home", "max"),
        away_final=("away", "max"),
    )
    return [
        GoldGame(int(pk), r.game_date, int(r.pitches), int(r.half_innings), int(r.home_final), int(r.away_final))
        for pk, r in agg.iterrows()
    ]


def branch_games(table, branch: str, start: date, end: date) -> list[GoldGame]:
    """The games played in [start, end] as the branch holds them (whole games, even if they span other days)."""
    snapshot = table.snapshot_by_name(branch)
    if snapshot is None:
        raise ValueError(f"no branch {branch!r}")
    window = And(GreaterThanOrEqual("game_date", start.isoformat()), LessThanOrEqual("game_date", end.isoformat()))
    pks = table.scan(row_filter=window, selected_fields=("game_pk",), snapshot_id=snapshot.snapshot_id)
    pks = sorted(set(pks.to_arrow()["game_pk"].to_pylist()))
    if not pks:
        return []
    rows = table.scan(
        row_filter=In("game_pk", pks), selected_fields=tuple(GAME_COLUMNS), snapshot_id=snapshot.snapshot_id
    ).to_pandas()
    return gold_games(rows)


def failures(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if r.severity == ERROR and r.status == FAIL]


def audit(table, branch: str, scheduled: list[ScheduledGame], start: date, end: date) -> list[CheckResult]:
    return check_gold(scheduled, branch_games(table, branch, start, end), start, end)


def is_ancestor(table, ancestor_id: int, snapshot_id: int) -> bool:
    current = table.snapshot_by_id(snapshot_id)
    while current is not None:
        if current.snapshot_id == ancestor_id:
            return True
        current = table.snapshot_by_id(current.parent_snapshot_id) if current.parent_snapshot_id else None
    return False


def fast_forward(table, branch: str) -> int:
    """Move main to `branch`'s snapshot, only if that keeps every commit on main (Spark: CALL system.fast_forward).

    The commit also asserts main's snapshot id, so a writer that commits to main between this check and the
    commit makes the catalog reject it instead of losing that writer's data.
    """
    table.refresh()
    main, source = table.current_snapshot(), table.snapshot_by_name(branch)
    if main is not None and not is_ancestor(table, main.snapshot_id, source.snapshot_id):
        raise RuntimeError(f"main moved since {branch} was created; re-run the write-audit-publish from main")
    table.manage_snapshots().set_current_snapshot(source.snapshot_id).commit()
    return source.snapshot_id


def create_branch(table, branch: str) -> int:
    """A branch at main's current snapshot (replacing a stale branch of the same name)."""
    table.refresh()
    if table.current_snapshot() is None:
        raise RuntimeError(
            "main has no snapshot to branch from: bootstrap the table first with pipeline.lakehouse.load_iceberg"
        )
    main_id = table.current_snapshot().snapshot_id
    if table.metadata.refs.get(branch) is not None:
        table.manage_snapshots().remove_branch(branch).commit()
    table.manage_snapshots().create_branch(main_id, branch).commit()
    return main_id


def publish_if_clean(table, branch: str, results: list[CheckResult], drop_failed: bool = False) -> int | None:
    """Fast-forward main if the audit has no ERROR failures; return the published snapshot id, or None."""
    failed = failures(results)
    if failed:
        for r in failed:
            log.error("audit FAILED %s %s: %s", r.check_name, r.subject, r.observed)
        if drop_failed:
            table.manage_snapshots().remove_branch(branch).commit()
        return None
    snapshot_id = fast_forward(table, branch)
    table.manage_snapshots().remove_branch(branch).commit()  # main has it now; the branch is just a pointer
    return snapshot_id


def scheduled_games(client, seasons: set[int]) -> list[ScheduledGame]:
    games: list[ScheduledGame] = []
    for season in sorted(seasons):
        body = storage.get_json(client, config.BRONZE_BUCKET, f"schedule/season={season}/schedule.json")
        if body is None:
            raise SystemExit(f"No schedule for {season} in Bronze; run extract first")
        games += played_games(body)
    return games


def staged_days(client, days: list[date]) -> dict[date, pd.DataFrame]:
    """The transform's validated Silver days (staging Parquet; the Silver of record is the Iceberg table)."""
    from pipeline.load.load_postgres import read_silver_day

    staged = {}
    for day in days:
        df = read_silver_day(client, day)
        if df is not None:
            staged[day] = df
    return staged


def day_unchanged(table, day: date, silver_day: pd.DataFrame) -> bool:
    """True if main already holds exactly these rows for the day (same keys, same values)."""
    from pipeline.lakehouse.table import KEY, to_arrow

    staged = to_arrow(silver_day, table.schema())
    current = table.scan(row_filter=EqualTo("game_date", day.isoformat())).to_arrow().select(staged.column_names)
    if current.num_rows != staged.num_rows:
        return False
    order = [(k, "ascending") for k in KEY]
    return current.sort_by(order).equals(staged.cast(current.schema).sort_by(order))


def truncate_game(df: pd.DataFrame) -> pd.DataFrame:
    """DEMO ONLY (--inject-truncate-game): keep the first half of the day's first game, to fail the audit."""
    victim = df["game_pk"].iloc[0]
    rows = df[df["game_pk"] == victim].sort_values(["at_bat_number", "pitch_number"])
    log.warning("INJECTED FAULT: game %s cut from %d to %d pitches", victim, len(rows), len(rows) // 2)
    return df.drop(rows.index[len(rows) // 2 :])


def run_wap(table, start: date, end: date, branch: str, scheduled, staged: dict, drop_failed: bool = False) -> str:
    """Write-audit-publish [start, end]. Returns 'published', 'unchanged' or 'failed'.

    'unchanged': every staged day already equals main, so nothing is written and main keeps its snapshot. A rerun
    of an already published day (a retry, a backfill run twice) leaves the table exactly as it was.
    """
    from pipeline.lakehouse.table import write_day

    if staged and all(day_unchanged(table, day, df) for day, df in staged.items()):
        log.info("WAP %s..%s: all %d day(s) already on main, unchanged; nothing to publish", start, end, len(staged))
        return "unchanged"
    base = create_branch(table, branch)
    for day, df in sorted(staged.items()):
        write_day(table, day, df, branch=branch)
    table.refresh()
    results = audit(table, branch, scheduled, start, end)
    for r in results:
        log.info("audit %s %s [%s]: %s - %s", r.subject, r.check_name, r.severity, r.status, r.observed)
    published = publish_if_clean(table, branch, results, drop_failed)
    log.info(
        "WAP %s..%s: %d pitches written to %s (from main@%s); %d checks, %d ERROR failures; %s",
        start,
        end,
        sum(len(df) for df in staged.values()),
        branch,
        base,
        len(results),
        len(failures(results)),
        f"published: main -> {published}" if published else "NOT published, main unchanged",
    )
    return "failed" if published is None else "published"


def transform_manifest_days(client) -> list[date]:
    manifest = storage.get_json(client, config.SILVER_BUCKET, "_state/last_transform_run.json")
    if manifest is None:
        raise SystemExit("No transform run found in Silver; run transform first or pass a date range")
    return [parse_date(d) for d in manifest["dates"]]


def main() -> None:
    from pipeline.lakehouse.load_iceberg import silver_days

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-date", type=parse_date, help="default: the dates of the last transform run")
    parser.add_argument("--end-date", type=parse_date)
    parser.add_argument("--branch", help="default: audit-<start-date>")
    parser.add_argument("--drop-failed", action="store_true", help="remove the branch if the audit fails")
    parser.add_argument("--inject-truncate-game", action="store_true", help=argparse.SUPPRESS)  # failure demo only
    args = parser.parse_args()

    client = storage.s3_client()
    if args.start_date and args.end_date:
        start, end = args.start_date, args.end_date
        days = silver_days(client, start, end)
    elif args.start_date or args.end_date:
        raise SystemExit("Pass both --start-date and --end-date, or neither")
    else:
        days = transform_manifest_days(client)
        if not days:
            log.info("The last transform run wrote no days; nothing to publish")
            return
        start, end = min(days), max(days)

    staged = staged_days(client, days)
    # Failure demo only: also switchable by environment, which is how the Airflow DAG's param reaches it.
    inject = args.inject_truncate_game or os.getenv("WAP_INJECT_TRUNCATE_GAME", "").lower() == "true"
    if inject and staged:
        first = min(staged)
        staged[first] = truncate_game(staged[first])
    from pipeline.lakehouse.table import create_table

    table = create_table(iceberg_catalog(), config.ICEBERG_TABLE)  # no-op if it exists
    scheduled = scheduled_games(client, {start.year, end.year})
    outcome = run_wap(
        table, start, end, args.branch or f"audit-{start.isoformat()}", scheduled, staged, args.drop_failed
    )
    if outcome == "failed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
