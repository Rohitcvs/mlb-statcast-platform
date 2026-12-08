"""Scheduled Iceberg maintenance for silver.pitches (the weekly lakehouse_maintenance DAG runs each step).

    python -m pipeline.lakehouse.maintenance compact       # rewrite small files, one month partition at a time
    python -m pipeline.lakehouse.maintenance expire        # snapshots older than 7 days; stale audit branches
    python -m pipeline.lakehouse.maintenance orphans       # files no snapshot references, older than 3 days
    python -m pipeline.lakehouse.maintenance tag-seasons [--as-of YYYY-MM-DD]   # season-YYYY once a season is done

Retention policy (docs/iceberg.md, "Maintenance policy"):
- Ordinary snapshots live 7 days: a week of time travel and rollback, then their files are deleted.
- Season tags (season-2025, season-2026) are kept indefinitely: a tag has no max-ref-age, and snapshot expiry
  never removes a snapshot a tag points at. They pin that season's files, which is the point.
- Failed write-audit-publish branches (audit-*) are kept 7 days for inspection, then dropped, so they stop
  pinning files.
- Orphan files (written by a crashed or failed writer, never committed) are deleted after 3 days. Never sooner:
  a writer that is still running has uncommitted files that look exactly like orphans.

Compaction runs per month partition instead of over the whole table, so Spark only holds one month's rows
(~120,000 pitches, ~5 MB) at a time: the whole-table rewrite in the Phase 5 demo peaked at 1.94 GiB.

The last line printed is a JSON summary (Airflow keeps it as the task's XCom).
"""

import argparse
import json
import logging
from datetime import date, datetime, timedelta, timezone

from pipeline.common import config, storage
from pipeline.common.dates import parse_date

log = logging.getLogger("maintenance")

SNAPSHOT_RETENTION_DAYS = 7
AUDIT_BRANCH_RETENTION_DAYS = 7
ORPHAN_RETENTION_DAYS = 3
SEASON_TAG = "season-{season}"
T = f"lakehouse.{config.ICEBERG_TABLE}"


def month_window(month_start: date) -> tuple[date, date]:
    """[first day of the month, first day of the next month)."""
    nxt = date(month_start.year + month_start.month // 12, month_start.month % 12 + 1, 1)
    return month_start, nxt


def partition_filter(month_start: date) -> str:
    start, end = month_window(month_start)
    return f"game_date >= '{start.isoformat()}' AND game_date < '{end.isoformat()}'"


def ts(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


# ------------------------------------------------------------------------------------------- Spark steps


def months_to_compact(spark) -> list[tuple[date, int]]:
    """Months whose live data is spread over more than one file (new days appended since the last compaction)."""
    rows = spark.sql(
        f"SELECT trunc(readable_metrics.game_date.lower_bound, 'MM') AS month, count(*) AS files "
        f"FROM {T}.files GROUP BY 1 HAVING count(*) > 1 ORDER BY 1"
    ).collect()
    return [(r.month, r.files) for r in rows]


def compact(spark) -> dict:
    done = []
    for month, files in months_to_compact(spark):
        r = spark.sql(
            f"CALL lakehouse.system.rewrite_data_files(table => '{T}', where => \"{partition_filter(month)}\", "
            "options => map('min-input-files', '2'))"
        ).collect()[0]
        log.info(
            "compacted %s: %d files -> %d",
            month.strftime("%Y-%m"),
            r.rewritten_data_files_count,
            r.added_data_files_count,
        )
        done.append({"month": month.strftime("%Y-%m"), "before": files, "after": r.added_data_files_count})
    r = spark.sql(f"CALL lakehouse.system.rewrite_manifests('{T}')").collect()[0]
    return {
        "months": done,
        "manifests_rewritten": r.rewritten_manifests_count,
        "manifests_added": r.added_manifests_count,
    }


def stale_audit_branches(spark, now: datetime) -> list[str]:
    cutoff = now - timedelta(days=AUDIT_BRANCH_RETENTION_DAYS)
    rows = spark.sql(
        f"SELECT r.name, s.committed_at FROM {T}.refs r JOIN {T}.snapshots s ON r.snapshot_id = s.snapshot_id "
        "WHERE r.type = 'BRANCH' AND r.name LIKE 'audit-%'"
    ).collect()
    return [r.name for r in rows if r.committed_at.replace(tzinfo=timezone.utc) < cutoff]


def expire(spark, now: datetime) -> dict:
    dropped = stale_audit_branches(spark, now)
    for name in dropped:
        spark.sql(f"ALTER TABLE {T} DROP BRANCH `{name}`")
        log.info("dropped stale audit branch %s", name)
    r = spark.sql(
        f"CALL lakehouse.system.expire_snapshots(table => '{T}', "
        f"older_than => TIMESTAMP '{ts(now - timedelta(days=SNAPSHOT_RETENTION_DAYS))}', retain_last => 1)"
    ).collect()[0]
    return {
        "dropped_branches": dropped,
        "deleted_data_files": r.deleted_data_files_count,
        "deleted_manifests": r.deleted_manifest_files_count,
        "deleted_manifest_lists": r.deleted_manifest_lists_count,
        "snapshots_left": spark.sql(f"SELECT count(*) FROM {T}.snapshots").collect()[0][0],
    }


def orphans(spark, now: datetime) -> dict:
    rows = spark.sql(
        f"CALL lakehouse.system.remove_orphan_files(table => '{T}', "
        f"older_than => TIMESTAMP '{ts(now - timedelta(days=ORPHAN_RETENTION_DAYS))}', "
        # list through the table's FileIO (S3FileIO), not Hadoop: the image has no Hadoop s3:// filesystem
        "prefix_listing => true)"
    ).collect()
    return {"orphans_deleted": len(rows)}


# ------------------------------------------------------------------------------------------- season tags


def bronze_seasons(client) -> list[int]:
    keys = client.list_objects_v2(Bucket=config.BRONZE_BUCKET, Prefix="schedule/season=").get("Contents", [])
    return sorted({int(k["Key"].split("season=")[1].split("/")[0]) for k in keys})


def season_complete(last_game_date: date, as_of: date) -> bool:
    """A regular season is complete once its last scheduled game date is in the past."""
    return last_game_date < as_of


def tag_seasons(table, client, as_of: date) -> dict:
    """Tag main as season-YYYY once a season is over AND main holds every played game with its final score.

    The completeness audit is the same one write-audit-publish uses, run over the whole season on main, so a
    tag certifies a complete season. A finished season that fails the audit raises (the task fails and alerts)
    instead of tagging an incomplete one.
    """
    from pipeline.common.schedule import played_games
    from pipeline.lakehouse.wap import audit, failures

    result = {"tagged": [], "already_tagged": [], "in_progress": []}
    for season in bronze_seasons(client):
        name = SEASON_TAG.format(season=season)
        if name in table.metadata.refs:
            result["already_tagged"].append(name)
            continue
        games = played_games(storage.get_json(client, config.BRONZE_BUCKET, f"schedule/season={season}/schedule.json"))
        if not games:
            continue
        first, last = min(g.official_date for g in games), max(g.official_date for g in games)
        if not season_complete(last, as_of):
            result["in_progress"].append(season)
            continue
        results = audit(table, "main", games, first, last)
        failed = failures(results)
        if failed:
            raise RuntimeError(
                f"{season} is over but main fails {len(failed)} completeness check(s), e.g. "
                f"{failed[0].check_name} {failed[0].subject}: {failed[0].observed}; not tagging"
            )
        snapshot = table.current_snapshot().snapshot_id
        table.manage_snapshots().create_tag(snapshot, name).commit()  # no max-ref-age: kept indefinitely
        log.info("tagged %s at snapshot %s (%d games audited)", name, snapshot, len(games))
        result["tagged"].append({"tag": name, "snapshot_id": snapshot, "games": len(games)})
    return result


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["compact", "expire", "orphans", "tag-seasons"])
    parser.add_argument("--as-of", type=parse_date, help="tag-seasons: today (default: the real today)")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)

    if args.step == "tag-seasons":
        from pipeline.lakehouse.catalog import pitches_table

        summary = tag_seasons(pitches_table(), storage.s3_client(), args.as_of or now.date())
    else:
        from pipeline.lakehouse.catalog import spark_session

        spark = spark_session(f"maintenance-{args.step}")
        try:
            summary = {"compact": compact, "expire": expire, "orphans": orphans}[args.step](
                *((spark,) if args.step == "compact" else (spark, now))
            )
        finally:
            spark.stop()
    print(json.dumps({"step": args.step, **summary}, default=str), flush=True)


if __name__ == "__main__":
    main()
