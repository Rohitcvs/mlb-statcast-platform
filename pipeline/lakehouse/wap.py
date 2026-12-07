"""Write-audit-publish (WAP) with an Iceberg branch: new data becomes visible on main only after it passes the checks.

    python -m pipeline.lakehouse.wap --start-date 2026-09-27 --end-date 2026-09-27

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
import warnings
from datetime import date

import pandas as pd
from pyiceberg.expressions import And, GreaterThanOrEqual, In, LessThanOrEqual

from pipeline.common import config, storage
from pipeline.common.dates import parse_date
from pipeline.common.schedule import ScheduledGame, played_games
from pipeline.lakehouse.catalog import rest_catalog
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


def main() -> None:
    from pipeline.lakehouse.load_iceberg import load_days, silver_days

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-date", type=parse_date, required=True)
    parser.add_argument("--end-date", type=parse_date, required=True)
    parser.add_argument("--branch", help="default: audit-<start-date>")
    parser.add_argument("--drop-failed", action="store_true", help="remove the branch if the audit fails")
    args = parser.parse_args()
    branch = args.branch or f"audit-{args.start_date.isoformat()}"

    client = storage.s3_client()
    table = rest_catalog().load_table(config.ICEBERG_TABLE)
    base = create_branch(table, branch)
    loaded = load_days(table, client, silver_days(client, args.start_date, args.end_date), branch=branch)
    table.refresh()
    results = audit(
        table,
        branch,
        scheduled_games(client, {args.start_date.year, args.end_date.year}),
        args.start_date,
        args.end_date,
    )
    for r in results:
        log.info("audit %s %s [%s]: %s - %s", r.subject, r.check_name, r.severity, r.status, r.observed)
    published = publish_if_clean(table, branch, results, args.drop_failed)
    log.info(
        "WAP %s..%s: %d pitches written to %s (from main@%s); %d checks, %d ERROR failures; %s",
        args.start_date,
        args.end_date,
        loaded,
        branch,
        base,
        len(results),
        len(failures(results)),
        f"published: main -> {published}" if published else "NOT published, main unchanged",
    )
    if published is None:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
