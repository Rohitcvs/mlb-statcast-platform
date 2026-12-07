"""Iceberg feature demonstrations on silver.pitches, run with Spark (and DuckDB/PyIceberg for the engine check).

    python -m pipeline.lakehouse.demo engines        # the same table read by Spark, DuckDB and PyIceberg
    python -m pipeline.lakehouse.demo time-travel    # query as of an earlier snapshot / tag; what changed
    python -m pipeline.lakehouse.demo schema         # add + rename a column with no data file rewritten
    python -m pipeline.lakehouse.demo wap-fail       # a bad load on a branch fails the audit, main unchanged
    python -m pipeline.lakehouse.demo rollback       # roll main back to an earlier snapshot, then forward
    python -m pipeline.lakehouse.demo partition      # days -> months, old files untouched
    python -m pipeline.lakehouse.demo maintenance    # compact files, rewrite manifests, expire snapshots
    python -m pipeline.lakehouse.demo inspect        # snapshots, refs, files per spec, bucket usage

Each step prints the numbers that docs/iceberg.md quotes. The steps change the table, so run them in the
order of docs/iceberg.md; `inspect` is read-only.
"""

import argparse
import logging
import warnings
from collections import Counter
from datetime import date, datetime, timezone

from pipeline.common import config, storage
from pipeline.lakehouse.catalog import duckdb_connection, pitches_table, spark_session
from pipeline.lakehouse.table import write_day
from pipeline.lakehouse.wap import audit, create_branch, publish_if_clean, scheduled_games
from pipeline.load.load_postgres import read_silver_day

log = logging.getLogger("demo")
warnings.filterwarnings("ignore", message="Delete operation did not match any records")
T = f"lakehouse.{config.ICEBERG_TABLE}"


def out(label: str, value) -> None:
    print(f"  {label:<58} {value}", flush=True)


def bucket_usage(prefix: str = "") -> dict[str, tuple[int, int]]:
    """(objects, bytes) under the lakehouse bucket, by kind: data files, manifests/manifest lists, metadata.json."""
    usage: Counter = Counter()
    count: Counter = Counter()
    client = storage.s3_client()
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=config.LAKEHOUSE_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            kind = (
                "data (.parquet)"
                if key.endswith(".parquet")
                else "manifest lists (snap-*.avro)"
                if "/snap-" in key
                else "manifests (.avro)"
                if key.endswith(".avro")
                else "table metadata (.metadata.json)"
                if key.endswith(".metadata.json")
                else "other"
            )
            count[kind] += 1
            usage[kind] += obj["Size"]
    return {k: (count[k], usage[k]) for k in sorted(count)}


def print_usage(title: str) -> None:
    usage = bucket_usage()
    print(f"{title}: s3://{config.LAKEHOUSE_BUCKET}", flush=True)
    for kind, (n, size) in usage.items():
        out(kind, f"{n:>6} objects {size / 1e6:>9.2f} MB")
    out("total", f"{sum(n for n, _ in usage.values()):>6} objects {sum(s for _, s in usage.values()) / 1e6:>9.2f} MB")


def scalar(spark, query: str):
    return spark.sql(query).collect()[0][0]


def snapshot_of(spark, ref: str) -> int:
    return scalar(spark, f"SELECT snapshot_id FROM {T}.refs WHERE name = '{ref}'")


# ------------------------------------------------------------------------------------------------ steps


def engines(spark) -> None:
    query = "SELECT count(*), count(DISTINCT game_pk), min(game_date), max(game_date), round(avg(release_speed), 3)"
    print("Spark 4.1 (Iceberg runtime 1.12, JVM):", flush=True)
    out("pitches, games, first, last, avg release_speed", spark.sql(f"{query} FROM {T}").collect()[0][:])
    con = duckdb_connection()
    print("DuckDB (iceberg extension, C++):", flush=True)
    out("pitches, games, first, last, avg release_speed", con.execute(f"{query} FROM {T}").fetchone())
    arrow = pitches_table().scan(selected_fields=("game_pk", "game_date", "release_speed")).to_arrow()
    import pyarrow.compute as pc

    print("PyIceberg (Python + Arrow):", flush=True)
    out(
        "pitches, games, first, last, avg release_speed",
        (
            arrow.num_rows,
            len(pc.unique(arrow["game_pk"])),
            pc.min(arrow["game_date"]).as_py(),
            pc.max(arrow["game_date"]).as_py(),
            round(pc.mean(arrow["release_speed"]).as_py(), 3),
        ),
    )


def time_travel(spark) -> None:
    snaps = spark.sql(f"SELECT snapshot_id, committed_at, operation FROM {T}.snapshots ORDER BY committed_at").collect()
    out("snapshots in the table", len(snaps))
    tag = snapshot_of(spark, "season-2025")
    now = spark.sql(f"SELECT count(*), max(game_date) FROM {T}").collect()[0]
    then = spark.sql(f"SELECT count(*), max(game_date) FROM {T} VERSION AS OF 'season-2025'").collect()[0]
    out(f"VERSION AS OF 'season-2025' (snapshot {tag}): pitches, last day", tuple(then))
    out("current main: pitches, last day", tuple(now))

    # A timestamp works too: the table as it was at that moment (the snapshot current then).
    mid = snaps[len(snaps) * 3 // 4]
    ts = mid.committed_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    at = spark.sql(f"SELECT count(*), max(game_date) FROM {T} TIMESTAMP AS OF '{ts}'").collect()[0]
    out(f"TIMESTAMP AS OF '{ts}': pitches, last day", tuple(at))

    # What changed between two snapshots: an incremental read returns only the rows appended in between.
    added = (
        spark.read.format("iceberg")
        .option("start-snapshot-id", str(mid.snapshot_id))
        .option("end-snapshot-id", str(snapshot_of(spark, "main")))
        .load(T)
    )
    out(
        "incremental read since that snapshot: pitches, days",
        tuple(added.selectExpr("count(*)", "count(DISTINCT game_date)").collect()[0]),
    )
    by_team_then = spark.sql(f"SELECT count(*) FROM {T} VERSION AS OF {tag} WHERE home_team = 'SEA'").collect()[0][0]
    by_team_now = scalar(spark, f"SELECT count(*) FROM {T} WHERE home_team = 'SEA'")
    out("pitches at SEA home games: at the tag -> now", f"{by_team_then} -> {by_team_now}")


def files_of(spark) -> set[str]:
    """The data files main's current snapshot reads."""
    return {r[0] for r in spark.sql(f"SELECT file_path FROM {T}.files").collect()}


def schema(spark) -> None:
    before_files = files_of(spark)
    before_snapshot = snapshot_of(spark, "main")
    before_bytes = bucket_usage()["data (.parquet)"]
    out("data files before", len(before_files))

    spark.sql(
        f"ALTER TABLE {T} ADD COLUMN is_automatic_pitch boolean "
        "COMMENT 'automatic ball or strike; null in files written before the column existed'"
    )
    spark.sql(f"ALTER TABLE {T} RENAME COLUMN fielder_2 TO catcher")
    after_files = files_of(spark)
    out("data files after ADD + RENAME (same paths?)", f"{len(after_files)} ({after_files == before_files})")
    out("data bytes before -> after", f"{before_bytes[1]} -> {bucket_usage()['data (.parquet)'][1]}")
    out(
        "snapshot after the DDL (schema changes make no snapshot)",
        f"{snapshot_of(spark, 'main')} (same: {snapshot_of(spark, 'main') == before_snapshot})",
    )
    row = spark.sql(f"SELECT catcher, is_automatic_pitch FROM {T} WHERE game_pk = 823617 LIMIT 1").collect()[0]
    out("current schema, game 823617: catcher, is_automatic_pitch", tuple(row))
    nulls = scalar(spark, f"SELECT count(*) FROM {T} WHERE is_automatic_pitch IS NULL")
    out("rows with is_automatic_pitch null (old files)", nulls)
    old = spark.sql(f"SELECT * FROM {T} VERSION AS OF {before_snapshot} LIMIT 1")
    out(
        "time travel to the pre-change snapshot reads columns",
        f"fielder_2 present: {'fielder_2' in old.columns}, catcher: {'catcher' in old.columns}, "
        f"is_automatic_pitch: {'is_automatic_pitch' in old.columns}",
    )
    out(
        "same snapshot, value of fielder_2 for 823617",
        scalar(spark, f"SELECT fielder_2 FROM {T} VERSION AS OF {before_snapshot} WHERE game_pk = 823617 LIMIT 1"),
    )
    # Spark doesn't show field ids; PyIceberg does. The renamed column kept its id, so old files still match it.
    sch = pitches_table().schema()
    out(
        "field ids (PyIceberg): catcher / is_automatic_pitch",
        f"{sch.find_field('catcher').field_id} / {sch.find_field('is_automatic_pitch').field_id}",
    )

    # Put the table back in step with Silver (the loader writes Silver's column names), also metadata-only.
    spark.sql(f"ALTER TABLE {T} RENAME COLUMN catcher TO fielder_2")
    spark.sql(f"ALTER TABLE {T} DROP COLUMN is_automatic_pitch")
    out("after RENAME back + DROP: data files unchanged", files_of(spark) == before_files)
    sch = pitches_table().schema()
    out("schema id now / last column id assigned", f"{sch.schema_id} / {pitches_table().metadata.last_column_id}")


def wap_fail(spark) -> None:
    """Reload 2026-09-26 with one game cut short, on a branch: the audit fails and main never sees it."""
    day = date(2026, 9, 26)
    table = pitches_table()
    main_before = table.current_snapshot().snapshot_id
    main_rows = scalar(spark, f"SELECT count(*) FROM {T} WHERE game_date = DATE '{day}'")
    branch = "audit-2026-09-26-bad"
    create_branch(table, branch)

    silver = read_silver_day(storage.s3_client(), day)
    victim = int(silver["game_pk"].iloc[0])
    keep = silver["game_pk"] != victim
    victim_rows = silver[~keep].sort_values(["at_bat_number", "pitch_number"])
    bad = silver[keep | silver.index.isin(victim_rows.index[: len(victim_rows) // 2])]  # first half only
    write_day(table, day, bad, branch=branch, properties={"pipeline.note": "demo: game cut short"})
    table.refresh()
    out(
        f"{day}: pitches on main / written to {branch}",
        f"{main_rows} / {len(bad)} (game {victim}: {len(victim_rows)} -> {len(victim_rows) // 2})",
    )

    results = audit(table, branch, scheduled_games(storage.s3_client(), {2026}), day, day)
    for r in results:
        out(f"  {r.check_name} [{r.severity}]", f"{r.status}: {r.observed}")
        if r.status == "fail":
            out("    details", r.details)
    published = publish_if_clean(table, branch, results)
    table.refresh()
    out("published?", published)
    out("main snapshot unchanged", table.current_snapshot().snapshot_id == main_before)
    spark.sql(f"REFRESH TABLE {T}")  # Spark caches table metadata; PyIceberg committed behind its back
    out(f"{day} on main still has", scalar(spark, f"SELECT count(*) FROM {T} WHERE game_date = DATE '{day}'"))
    out(
        f"{day} on the branch has",
        scalar(spark, f"SELECT count(*) FROM {T} VERSION AS OF '{branch}' WHERE game_date = DATE '{day}'"),
    )
    table.manage_snapshots().remove_branch(branch).commit()
    out("branch removed (its files go at the next snapshot expiry)", branch not in pitches_table().metadata.refs)


def rollback(spark) -> None:
    hist = spark.sql(
        f"SELECT made_current_at, snapshot_id, is_current_ancestor FROM {T}.history ORDER BY made_current_at"
    ).collect()
    current = snapshot_of(spark, "main")
    # The snapshot before the last publish (main without 2026-09-27): the parent of main's current snapshot.
    target = scalar(spark, f"SELECT parent_id FROM {T}.snapshots WHERE snapshot_id = {current}")
    count = lambda: spark.sql(f"SELECT count(*), max(game_date) FROM {T}").collect()[0]  # noqa: E731
    out("history entries; current snapshot", f"{len(hist)}; {current}")
    out("main now: pitches, last day", tuple(count()))
    spark.sql(f"CALL lakehouse.system.rollback_to_snapshot('{T}', {target})")
    out(f"after rollback_to_snapshot({target})", tuple(count()))
    out(
        "the newer snapshot still exists (not deleted)",
        scalar(spark, f"SELECT count(*) FROM {T}.snapshots WHERE snapshot_id = {current}") == 1,
    )
    out(
        "is_current_ancestor of the newer snapshot",
        scalar(
            spark,
            f"SELECT is_current_ancestor FROM {T}.history WHERE snapshot_id = {current} "
            "ORDER BY made_current_at DESC LIMIT 1",
        ),
    )
    # Forward again: set_current_snapshot accepts any snapshot, ancestor or not (rollback_to_snapshot doesn't).
    spark.sql(f"CALL lakehouse.system.set_current_snapshot('{T}', {current})")
    out(f"after set_current_snapshot({current})", tuple(count()))


def partition(spark) -> None:
    before = spark.sql(
        f"SELECT spec_id, count(*), round(avg(file_size_in_bytes)/1e3) FROM {T}.files GROUP BY spec_id"
    ).collect()
    out("files per spec before (spec, files, avg KB)", [tuple(r) for r in before])
    spark.sql(f"ALTER TABLE {T} REPLACE PARTITION FIELD game_date_day WITH months(game_date) AS game_date_month")
    out("specs now", [s.spec_id for s in pitches_table().specs().values()])
    out(
        "files rewritten by the spec change",
        sum(
            r[1]
            for r in spark.sql(f"SELECT spec_id, count(*) FROM {T}.files WHERE spec_id <> 0 GROUP BY spec_id").collect()
        ),
    )

    # New writes use the new spec; reload the last day (idempotent) to see one.
    day = date(2026, 9, 27)
    write_day(
        pitches_table(),
        day,
        read_silver_day(storage.s3_client(), day),
        properties={"pipeline.note": "demo: first write under the month spec"},
    )
    spark.sql(f"REFRESH TABLE {T}")
    after = spark.sql(
        f"SELECT spec_id, count(*), round(avg(file_size_in_bytes)/1e3), min(partition) FROM {T}.files "
        "GROUP BY spec_id ORDER BY spec_id"
    ).collect()
    out("files per spec after (spec, files, avg KB, a partition)", [tuple(r) for r in after])

    # Queries don't change: a filter on game_date prunes both layouts.
    q = f"SELECT count(*) FROM {T} WHERE game_date BETWEEN DATE '2026-09-20' AND DATE '2026-09-27'"
    out("pitches 2026-09-20..27 (same query as before the change)", scalar(spark, q))
    plan = spark.sql(f"EXPLAIN {q}").collect()[0][0]
    out("Spark plan pushes the game_date filter into the Iceberg scan", "game_date" in plan and "BatchScan" in plan)
    table = pitches_table()
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

    planned = list(
        table.scan(
            row_filter=And(GreaterThanOrEqual("game_date", "2026-09-20"), LessThanOrEqual("game_date", "2026-09-27"))
        ).plan_files()
    )
    out("files planned for that range (of all files)", f"{len(planned)} of {len(list(table.scan().plan_files()))}")


def expired(r) -> str:
    return f"{r.deleted_data_files_count} / {r.deleted_manifest_files_count} / {r.deleted_manifest_lists_count}"


def maintenance(spark) -> None:
    def state(title):
        files = spark.sql(
            f"SELECT count(*), round(sum(file_size_in_bytes)/1e6, 2), round(avg(file_size_in_bytes)/1e3) FROM {T}.files"
        ).collect()[0]
        manifests = scalar(spark, f"SELECT count(*) FROM {T}.manifests")
        snaps = scalar(spark, f"SELECT count(*) FROM {T}.snapshots")
        refs = [tuple(r) for r in spark.sql(f"SELECT name, type FROM {T}.refs ORDER BY name").collect()]
        print(f"{title}:", flush=True)
        out("live data files (files, MB, avg KB)", tuple(files))
        out("manifests in main's snapshot / snapshots / refs", f"{manifests} / {snaps} / {refs}")
        print_usage("  bucket")

    state("Before")
    print("rewrite_data_files (compaction):", flush=True)
    r = spark.sql(
        f"CALL lakehouse.system.rewrite_data_files(table => '{T}', "
        "options => map('rewrite-all', 'true', 'max-concurrent-file-group-rewrites', '2'))"
    ).collect()[0]
    out(
        "rewritten files -> added files, MB rewritten",
        f"{r.rewritten_data_files_count} -> {r.added_data_files_count}, {r.rewritten_bytes_count / 1e6:.2f}",
    )
    r = spark.sql(f"CALL lakehouse.system.rewrite_manifests('{T}')").collect()[0]
    out("rewrite_manifests: rewritten -> added", f"{r.rewritten_manifests_count} -> {r.added_manifests_count}")
    state("After compaction (old files still referenced by old snapshots)")

    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print("expire_snapshots (keep only the current snapshot of each branch/tag):", flush=True)
    r = spark.sql(
        f"CALL lakehouse.system.expire_snapshots(table => '{T}', older_than => TIMESTAMP '{now}', retain_last => 1)"
    ).collect()[0]
    out("deleted data files / manifests / manifest lists", expired(r))
    state("After expiry (refs keep their snapshots)")

    if "season-2025" in pitches_table().metadata.refs:
        print("drop the tag, expire again:", flush=True)
        spark.sql(f"ALTER TABLE {T} DROP TAG `season-2025`")
        r = spark.sql(
            f"CALL lakehouse.system.expire_snapshots(table => '{T}', older_than => TIMESTAMP '{now}', retain_last => 1)"
        ).collect()[0]
        out("deleted data files / manifests / manifest lists", expired(r))
    # remove_orphan_files (files no snapshot ever referenced, e.g. from a crashed writer) refuses an interval under
    # 24 hours, so a writer still in flight can't lose its files: it belongs in scheduled maintenance, not here.
    state("After")
    out("pitches still (count)", scalar(spark, f"SELECT count(*) FROM {T}"))


def inspect(spark) -> None:
    out("snapshots", scalar(spark, f"SELECT count(*) FROM {T}.snapshots"))
    out("refs", [tuple(r) for r in spark.sql(f"SELECT name, type, snapshot_id FROM {T}.refs").collect()])
    out(
        "files per spec (spec, files, MB)",
        [
            tuple(r)
            for r in spark.sql(
                f"SELECT spec_id, count(*), round(sum(file_size_in_bytes)/1e6, 2) FROM {T}.files GROUP BY spec_id"
            ).collect()
        ],
    )
    out("rows", scalar(spark, f"SELECT count(*) FROM {T}"))
    for r in spark.sql(
        f"SELECT spec_id, partition, count(*) AS files, sum(record_count) AS rows_, "
        f"round(sum(file_size_in_bytes)/1e6, 2) AS mb FROM {T}.files GROUP BY 1, 2 ORDER BY 1, 2"
    ).collect():
        out(f"  spec {r.spec_id} {r.partition.asDict()}", f"{r.files} files, {r.rows_} rows, {r.mb} MB")
    print_usage("bucket")


STEPS = {
    "engines": engines,
    "time-travel": time_travel,
    "schema": schema,
    "wap-fail": wap_fail,
    "rollback": rollback,
    "partition": partition,
    "maintenance": maintenance,
    "inspect": inspect,
}


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=list(STEPS))
    step = parser.parse_args().step
    print(f"== {step} ({datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC)", flush=True)
    spark = spark_session(f"demo-{step}")
    try:
        STEPS[step](spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
