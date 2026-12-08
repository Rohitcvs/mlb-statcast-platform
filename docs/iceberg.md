# Lakehouse: Apache Iceberg

Silver pitches live in an Apache Iceberg table, `silver.pitches`, on the same RustFS object store. Since
Phase 6 it is the **Silver of record**: the daily Airflow run publishes each day into it through
write-audit-publish, and Gold is loaded from its main branch ([orchestration.md](orchestration.md)). Spark,
DuckDB and PyIceberg all read and write it through one catalog. This page explains the concepts as the project
uses them, then shows each feature on the real table with the numbers from the run.

- [Concepts](#concepts)
- [What was built](#what-was-built)
- [Reconciliation with Gold](#reconciliation-with-gold)
- [Demonstrations](#demonstrations)
- [Write-audit-publish vs the current gate](#write-audit-publish-vs-the-current-gate)
- [Maintenance policy](#maintenance-policy)
- [Catalog: local now, production later](#catalog-local-now-production-later)
- [Memory](#memory)
- [Run it](#run-it)
- [Tests](#tests)
- [Limitations and choices](#limitations-and-choices)

## Concepts

### Table format vs file format

**Parquet is a file format:** one file, its columns, and statistics for that file. Silver today is a folder of
Parquet files, one per day (`s3://silver/statcast/game_date=2026-09-27/statcast.parquet`). The "table" exists
only by convention, through the folder names. Nothing says which files make up the table right now, so:
- Replacing a day isn't atomic: a reader can see the old file, the new one, both, or neither.
- A column's type or name can't change without rewriting every file.

**Iceberg is a table format:** a specification for *metadata files* that list exactly which Parquet files make up
the table at each point in time, with the schema and partitioning that apply. The data is still Parquet. What
Iceberg adds is the bookkeeping that turns a pile of files into a table with transactions.

### Metadata, manifests and snapshots

Every Iceberg table is a tree of files, all in object storage
(`s3://lakehouse/silver/pitches/{metadata,data}/`):

```text
catalog: silver.pitches -> metadata/00412-....metadata.json          (current pointer)
  metadata.json   schemas, partition specs, sort order, properties, every snapshot, branches and tags
    snapshot      one version of the table: a manifest list (snap-....avro)
      manifest list   which manifests make up this snapshot, with partition ranges per manifest
        manifest      (....avro) a list of data files: path, partition, row count, per-column min/max/nulls
          data file   (....parquet) the rows
```

- **Each commit writes new files and never edits old ones.** It writes the new data files, then a new manifest,
  manifest list and metadata.json. The catalog then swaps one pointer, the table's current metadata.json, from
  the old file to the new one. If two writers race, one swap fails and that writer retries on top of the
  other's commit. That's optimistic concurrency, and why every commit is atomic.
- **A snapshot** is the table's complete state after a commit: its manifest list names every live data file.
  Old snapshots stay in metadata.json until they are expired. That is what makes time travel and rollback
  possible.
- **Planning a query is a metadata walk.** The engine reads the manifest list, skips manifests whose partition
  range can't match the filter, then skips data files whose min/max statistics can't match. It opens only the
  Parquet files that survive. No directory listing is involved, which matters on object storage, where listing
  is slow.

### Catalogs

The **catalog** maps a table name to its current metadata.json and performs the atomic pointer swap. That is
its only job; it doesn't hold data. Every engine must use the same catalog to agree on what the table is.

This project runs the **Iceberg REST catalog**, a small HTTP service (`iceberg-rest` in docker-compose.yml)
that speaks the open REST catalog protocol. Spark, PyIceberg and DuckDB each have a REST client, so none of
them needs to know how the catalog stores its pointers. In this case, that's a SQLite file on a Docker volume.

### Hidden partitioning

The table is partitioned by `day(game_date)`, a **transform** of a real column. Writers compute the partition
value from `game_date`, and readers filter on `game_date` like any other column. Iceberg maps the filter to
partitions itself. Compare Hive-style partitioning, where:
- the partition is a separate column (`game_date=...` in the path);
- every query must filter on that column to prune;
- a wrong value is silently written to the wrong folder.

With hidden partitioning, no query mentions the layout, which is why the layout can change later
([partition evolution](#3-partition-evolution)). Iceberg's transforms are `identity`, `year`, `month`, `day`,
`hour`, `bucket[N]` and `truncate[W]`.

### Schema evolution

Every column has a permanent **field id** (`game_pk` = 1, `game_date` = 2, ...). Data files store the field
ids, and readers match columns by id, not by name or position. So:
- **adding** a column is a metadata change: old files lack the id, and the column reads as null;
- **renaming** a column only changes the name attached to the id;
- **dropping** a column retires its id, which is never reused. A new column with the old name gets a new id,
  so old values can't reappear under it;
- **widening** a type (`int` → `long`, `float` → `double`) is allowed. Other type changes are not.

No data file is rewritten for any of these.

### Partition evolution

The partition **spec** is versioned too. Changing it, for example from days to months, creates spec 1.
Existing files keep spec 0, and new writes use spec 1. A query plans each file with the spec it was written
under, so mixed layouts read correctly without rewriting anything. Compaction can later rewrite old files into
the new spec, at a time of your choosing.

### Time travel

Since old snapshots are kept, a query can read any of them:
- `VERSION AS OF <snapshot id | branch | tag>`;
- `TIMESTAMP AS OF '<time>'`, meaning the snapshot that was current then.

An incremental read returns only the rows appended between two snapshots.

### Branches and tags

A **branch** is a named, movable pointer to a snapshot, like a git branch. `main` is the branch readers use by
default. Commits to another branch don't move main, so a branch can stage data invisibly. Publishing means
moving main to the branch's snapshot, either:
- a **fast-forward**, allowed only if main hasn't moved since the branch was created; or
- a **cherry-pick** of a snapshot.

A **tag** is a named, fixed pointer, for example the table at the end of the 2025 load. Branches and tags also
**retain** their snapshots: snapshot expiry never removes a snapshot a ref points at, nor the files it needs.

### Compaction

Every commit adds files: one small Parquet file per day here, and one manifest per commit. Many small files
slow planning and reading, because each file costs an object-store request and a footer read. **Compaction**
(`rewrite_data_files`) reads small files and writes fewer, larger ones in one commit. The rows don't change;
only the layout does. `rewrite_manifests` does the same for manifests. Old files are still referenced by older
snapshots, so compaction alone frees no storage.

### Snapshot expiry

`expire_snapshots` removes old snapshots from metadata.json. It then deletes the data files, manifests and
manifest lists that no remaining snapshot, branch or tag still needs. This is the step that frees storage, and
it ends time travel to the expired snapshots. `remove_orphan_files` deletes files no snapshot ever referenced,
for example from a crashed writer.

## What was built

| Piece | What it is |
|---|---|
| `iceberg-rest` (Compose, profile `lakehouse`) | The Apache Iceberg REST catalog, `apache/iceberg-rest-fixture:1.10.1` pinned by digest. The catalog is SQLite on the `iceberg_catalog` volume; data and metadata go to `s3://lakehouse/` on RustFS. 512 MB limit, JVM heap 256 MB. |
| `lakehouse` image (`pipeline/lakehouse/Dockerfile`) | Python 3.12 with PyIceberg 0.12, DuckDB 2.0 (iceberg/httpfs/avro extensions preinstalled) and PySpark 4.1.4. The Iceberg 1.12 Spark runtime and AWS bundle are resolved at build time. 2 GB limit, Spark driver 1 GB. |
| [table.py](../pipeline/lakehouse/table.py) | The table definition: Silver's 55 columns with explicit field ids. `game_pk, game_date, at_bat_number, pitch_number` are required, and the natural key is the identifier fields. Spec `months(game_date)` (new tables; the demos moved the live table from days to months), a sort order, zstd Parquet. Also the per-day write and read. |
| [load_iceberg.py](../pipeline/lakehouse/load_iceberg.py) | Silver days → the table, one commit per day: `overwrite(..., overwrite_filter = game_date = d)`, so a rerun replaces the day. `--branch`, `--tag`. |
| [wap.py](../pipeline/lakehouse/wap.py) | Write-audit-publish for a date range (below). |
| [reconcile.py](../pipeline/lakehouse/reconcile.py) | Pitches per game in Iceberg (DuckDB or PyIceberg) vs `gold.fact_pitch`, per season. |
| [demo.py](../pipeline/lakehouse/demo.py) | The demonstrations below, one subcommand each, run with Spark. |
| [catalog.py](../pipeline/lakehouse/catalog.py) | How each engine connects: PyIceberg, Spark (catalog `lakehouse` + Iceberg SQL extensions) and DuckDB (`ATTACH ... TYPE iceberg`). |

**Why PyIceberg writes and Spark maintains.** Silver is already one Arrow-friendly Parquet file per day, so a
load is "read a file, write a file, commit". PyIceberg does that in plain Python in under 2 s per day and
under 450 MB of memory. Spark would add a JVM, 1–2 GB and a 30 s start-up to the same copy. Spark is used
where PyIceberg can't help: SQL DDL for partition evolution, time travel by SQL, and the maintenance
procedures (`rewrite_data_files`, `rewrite_manifests`, `expire_snapshots`, `rollback_to_snapshot`). PyIceberg
0.12 has only snapshot expiry. Both engines commit through the same catalog, which is the point of a table
format.

**The REST catalog image.** The Apache Iceberg project publishes `apache/iceberg-rest-fixture`, a reference
server for its REST protocol. 1.10.1 is its newest versioned tag, pinned here by digest. It is test-grade: no
authentication, a single node, SQLite. The production alternatives are Apache Polaris or Lakekeeper, which add
auth, multi-tenancy and credential vending, at the cost of a bootstrap step and a warehouse setup. The engines
only speak the REST protocol, so switching later changes configuration, not code.

In Phase 5 the table was a copy of Silver. Phase 6 made it the Silver of record: `transform` still writes
Parquet, but only as staging for write-audit-publish, and `load_postgres --source iceberg` (the default) reads
main. Both the Airflow DAG and `scripts/run_daily.sh` run `wap` between transform and load.

## Reconciliation with Gold

After loading 2025 and 2026 (2026-09-27 through write-audit-publish), every game was compared:

| Season | Iceberg pitches | Gold pitches | Iceberg games | Gold games | Games differing |
|---|---:|---:|---:|---:|---:|
| 2025 | 712,527 | 712,527 | 2,430 | 2,430 | **0** |
| 2026 | 716,792 | 716,792 | 2,429 | 2,429 | **0** |

The result was the same read through DuckDB and through PyIceberg. It was the same again after all the
demonstrations, compaction, expiry and a final reload of 2026-09-27 into the month-partitioned table.

The load took 5 min 40 s per season (184 and 183 days, plus 1 by WAP), about 1.8 s per day including the
Silver read.

## Demonstrations

Run on 2026-12-07 against the full table, in this order. Each block is the output of
`python -m pipeline.lakehouse.demo <step>` (or the CLI named).

### Three engines, one table

The same query (`count(*)`, distinct games, first and last date, mean `release_speed`) through three engines
that share no code:

| Engine | Pitches | Games | First | Last | Avg release_speed |
|---|---:|---:|---|---|---:|
| Spark 4.1 (JVM, Iceberg runtime 1.12) | 1,429,319 | 4,859 | 2025-03-18 | 2026-09-27 | 89.498 |
| DuckDB 2.0 (C++, iceberg extension) | 1,429,319 | 4,859 | 2025-03-18 | 2026-09-27 | 89.498 |
| PyIceberg 0.12 (Python + Arrow) | 1,429,319 | 4,859 | 2025-03-18 | 2026-09-27 | 89.498 |

### 1. Time travel

At this point the table had 368 snapshots: one per loaded day (184 + 183), plus the WAP publish.

| Query | Pitches | Last day |
|---|---:|---|
| `VERSION AS OF 'season-2025'` (the tag made after the 2025 load) | 712,527 | 2025-09-28 |
| current main | 1,429,319 | 2026-09-27 |
| `TIMESTAMP AS OF '2026-12-07 01:52:00.489'` (mid-way through the 2026 load) | 1,069,035 | 2026-06-25 |

- **What changed since then:** an incremental read from that snapshot to main
  (`start-snapshot-id`/`end-snapshot-id`) returned **360,284** pitches over **91** days. That's exactly
  1,429,319 − 1,069,035.
- **Pitches at Seattle home games:** 23,914 at the tag, 47,412 now.

Time travel reads the files the old snapshot listed; nothing is reloaded or recomputed.

### 2. Schema evolution

`ALTER TABLE ... ADD COLUMN is_automatic_pitch boolean`, then `RENAME COLUMN fielder_2 TO catcher`:

| | Before | After |
|---|---|---|
| Data files | 368 | 368, the **same paths** |
| Data bytes | 78,358,767 | 78,358,767 |
| Current snapshot | 231653460551095849 | the same: schema changes make no snapshot, only a new metadata.json |

- **Current schema:** game 823617 reads `catcher = 620443`. `is_automatic_pitch` is null in all 1,429,319 rows,
  because no file has field id 57 yet.
- **The pre-change snapshot** (`VERSION AS OF 231653460551095849`) still reads `fielder_2 = 620443` and has no
  `catcher` or `is_automatic_pitch`. Time travel uses the schema each snapshot was written with.
- **The rename moved nothing:** `catcher` kept field id **7**, so the old files' column 7 is now read as
  `catcher`. The new column got id **57**.
- **Putting it back** (rename to `fielder_2`, drop `is_automatic_pitch`, because the loader writes Silver's
  names) was metadata-only too: the data files were unchanged. The schema id went back to 0, since Iceberg
  reuses an identical earlier schema. The last assigned column id stayed **57**, so a column added later gets
  58, never 57 again.

The same change in the Parquet Silver layer would mean rewriting 368 files. In Postgres, `ADD COLUMN` is also
cheap, but `sql/009`'s generated column rewrote the 1.4 M-row table.

### 3. Partition evolution

`ALTER TABLE ... REPLACE PARTITION FIELD game_date_day WITH months(game_date) AS game_date_month`:

| | Spec 0 `day(game_date)` | Spec 1 `month(game_date)` |
|---|---|---|
| Before | 368 files, 213 KB average | — |
| Right after the `ALTER` | 368 files: **0 rewritten** | 0 files |
| After reloading 2026-09-27 | 367 files | 1 file (199 KB, partition `game_date_month = 680` = 2026-09) |

The query `count(*) WHERE game_date BETWEEN '2026-09-20' AND '2026-09-27'` didn't change: **30,568** pitches.
PyIceberg planned **8 of 368** files: 7 day files plus the September month file. Each file is pruned with the
spec it was written under, and Spark's plan pushed the `game_date` filter into the Iceberg scan.

**When to do this.** Daily partitions here hold about 3,900 pitches, a ~210 KB file, while Iceberg's target
file size is 512 MB. Every query on a season opens 184 files and the planner reads 184 manifest entries.
Months give ~5 MB files and 7 partitions per season, and queries still prune by date. More generally, evolve
the spec when the data's volume or the dominant query changes. Example: a new filter on `pitcher` might add
`bucket(16, pitcher)`. Evolve without a migration window: old data keeps its layout until compaction rewrites
it.

**The trade-off.** With month partitions, reloading one day can no longer drop "the day's file". The overwrite
rewrites the month file without that day, then appends the day (copy-on-write). The final reload of
2026-09-27 did exactly that:

| Snapshot | Operation | Files added / deleted | Rows added / deleted |
|---|---|---|---|
| 3877615542339761617 | overwrite | 1 / 1 (September rewritten without the 27th) | 102,428 / 106,356 |
| 4011300926409681367 | append | 1 / 0 | 3,928 / 0 |

At ~4 MB per month file that's cheap. With much bigger partitions, merge-on-read (delete files instead of
rewrites) or keeping days and compacting would be the alternatives.

### 4. Write-audit-publish with a branch

**Passing load** (`python -m pipeline.lakehouse.wap --start-date 2026-09-27 --end-date 2026-09-27`):
1. Branch `audit-2026-09-27` was created at main's snapshot 5484903230724345352, and 3,928 pitches were
   written to it. Main still ended on 2026-09-26.
2. The audit rebuilt the 14 games from the branch's rows and ran the Gold checks against the 2026 schedule:

   | Check | Severity | Result |
   |---|---|---|
   | completeness.missing_games | error | pass: 14 of 14 games |
   | completeness.unscheduled_games | error | pass: none |
   | completeness.final_score | error | pass: 14 games match |
   | volume.game_pitches | warn | pass: 14 games in range |
   | volume.day_pitches | warn | pass: 3,928 pitches in 14 games (z = −1.15, 96% of typical) |

3. With 0 ERROR failures, main was fast-forwarded to the branch's snapshot (231653460551095849), and the
   branch was deleted.

**Failing load** (`demo wap-fail`): 2026-09-26 was reloaded on branch `audit-2026-09-26-bad` with game 822678
cut to its first half, 154 of 308 pitches:

| Check | Severity | Result |
|---|---|---|
| completeness.missing_games | error | pass: 13 of 13 games |
| completeness.unscheduled_games | error | pass: none |
| completeness.final_score | error | **fail**: 822678 official 7-1, rebuilt from the branch 0-1 |
| volume.game_pitches | warn | pass: 13 games in range |
| volume.day_pitches | warn | pass: 3,798 pitches in 13 games (z = +0.12) |

- **Main stayed put.** The publish was refused, and main's snapshot was unchanged. The day read **3,952**
  pitches on main and **3,798** on the branch.
- **The branch was kept for inspection, then dropped.** Its files went away at the next snapshot expiry.
- **Only the final-score check caught it.** Half a game, cut by innings, has a normal number of pitches per
  inning, and one short game in 13 barely moves the day's total. The volume checks are WARN for that reason;
  completeness against the official score is the ERROR that matters.

The unit tests also cover the race: if anyone commits to main after the branch is created, the fast-forward is
refused, because publishing would drop their commit.

### 5. Rollback

| Step | Pitches on main | Last day |
|---|---:|---|
| Before | 1,429,319 | 2026-09-27 |
| `CALL system.rollback_to_snapshot(t, 5484903230724345352)` (main before 2026-09-27 was published) | 1,425,391 | 2026-09-26 |
| `CALL system.set_current_snapshot(t, 231653460551095849)` (forward again) | 1,429,319 | 2026-09-27 |

A rollback only moves main's pointer. The newer snapshot still existed, just no longer as an ancestor of main
(`is_current_ancestor = false` in the `history` table), and setting it current brought it back. Neither step
copies or deletes data. `rollback_to_snapshot` accepts only an ancestor of main; `set_current_snapshot` accepts
any snapshot. Once a snapshot is expired, neither can reach it.

### 6. Compaction and snapshot expiry

Bucket `s3://lakehouse` at each step (`demo maintenance`, then `demo inspect`):

| Step | Live data files (avg) | Snapshots | Data objects | Manifests | Manifest lists | metadata.json | **Total** |
|---|---:|---:|---:|---:|---:|---:|---:|
| Before | 368 (213 KB), 78.36 MB | 374 | 371 / 78.94 MB | 374 / 3.30 MB | 374 / 4.32 MB | 101 / 24.61 MB | **1,220 objects, 111.18 MB** |
| `rewrite_data_files` + `rewrite_manifests` | **18** (3.3 MB), 59.51 MB | 376 | 389 / 138.45 MB | 378 / 3.61 MB | 376 / 4.33 MB | 101 / 24.74 MB | 1,244 objects, 171.14 MB |
| `expire_snapshots`, tag `season-2025` kept | 18 | 2 | 202 / 101.75 MB | 186 / 1.90 MB | 2 / 0.02 MB | 101 / 24.56 MB | 491 objects, 128.23 MB |
| tag dropped, expire again | 18 | 1 | 18 / 59.51 MB | 2 / 0.27 MB | 1 | 101 / 24.19 MB | 122 objects, 83.98 MB |
| metadata retention 100 → 20, compact again | **14** (one per month) | 1 | 14 / 59.35 MB | 2 / 0.04 MB | 1 | 21 / 4.24 MB | **38 objects, 63.64 MB** |

- **Before maintenance**, the 3 data objects beyond the 368 live files were the two failed-audit branch files
  and the day file replaced by the partition demo. Old snapshots still referenced them.
- **Compaction rewrote 368 files into 18, and 368 manifests into 2.** The same 1,429,319 rows take 59.5 MB
  instead of 78.4 MB, because larger files compress better.
- **Storage went up first.** Compaction is a new snapshot, and the old snapshots still need the old files:
  171 MB right after.
- **Expiry deleted 187 data files, 192 manifests and 374 manifest lists.** It kept 184 daily 2025 files, 42 MB:
  the `season-2025` tag still pointed at the snapshot that needs them. **Tags and branches are retention.**
  Dropping the tag and expiring again deleted those 184 files.
- **The metadata.json files were the biggest remaining cost.** Each one embeds the whole snapshot list, about
  240 KB with ~370 snapshots, and the table kept the last 100. Lowering
  `write.metadata.previous-versions-max` to 20 (now the table default) cut them to 4.2 MB.
- **The second compaction** merged the four months that came out as two files, giving 14 files, one per
  month.
- **`remove_orphan_files` was not run.** Spark refuses an interval under 24 hours, so a writer still in flight
  can't lose its files. It belongs in scheduled maintenance with the default 3 days.

**In production** this would be a scheduled job, for example weekly during the season:
1. compact the current month;
2. `expire_snapshots(older_than => 7 days, retain_last => N)`;
3. `remove_orphan_files` with the default 3-day window;
4. give tags a `max-ref-age` so retention is a decision, not an accident.

## Write-audit-publish vs the current gate

The batch pipeline ([data-quality.md](data-quality.md#the-daily-runner-the-gate-always-runs)) works like this:
- It checks the **file contract before publishing** Silver: a day that breaks the contract is never written.
- It checks **completeness and volume after publishing** Gold: `load` commits each day, `dbt build` refreshes
  the marts, and `dq all` runs last. An ERROR there marks the run failed, but the data is already visible.

| | Current: load, then gate | Iceberg WAP |
|---|---|---|
| When do readers see a bad day? | Right after `load`, until someone fixes it | Never: main doesn't move |
| What does a failure do? | Run is red; Gold and the marts hold the bad data; fix forward and reload | Run is red; main unchanged; the branch holds the bad data for inspection |
| Atomicity | Per day (one Postgres transaction per date) | Per run: any number of days publish in one pointer swap |
| Isolation of good days | Good days still load (isolated per partition) | All-or-nothing per branch. Per-day isolation needs one branch per day |
| Concurrency | Upserts are idempotent; the last writer wins | Fast-forward only if main hasn't moved; otherwise redo from the new main |
| Cost | None extra | One extra read of the audited days (about 1 s here), plus the branch's files until expiry |

- **WAP suits:** data with many readers where "never wrong" beats "always fresh". Examples: a published Gold
  table, or the marts a dashboard reads.
- **The current approach suits:** freshness first, with a loud alarm. Good days arrive even when one is broken.
- **They combine.** Keep per-day isolation in transform, then publish each day's Gold through a branch. The
  Postgres equivalent is a staging table that is checked and then swapped in one transaction.
  `stage_pitch` in `load_day` is halfway there: it stages, but checks only the key.

## Maintenance policy

Decided after Phase 5, applied by the weekly `lakehouse_maintenance` DAG
([pipeline/lakehouse/maintenance.py](../pipeline/lakehouse/maintenance.py)):

| Decision | Policy | Why |
|---|---|---|
| Partitioning | **monthly**, `months(game_date)` (spec 1) | a season is 7 partitions of ~100k rows (a few MB each) instead of 184 tiny daily files; a day filter still prunes to one month, and day rewrites are copy-on-write inside the month file |
| Compaction | **one month partition at a time**, `rewrite_data_files(where => <month>, min-input-files 2)`, then `rewrite_manifests` | only months with more than one file (each daily load adds one) are rewritten, and Spark holds one month in memory, not the table |
| Season tags | **`season-YYYY` once a season's last game date has passed and main passes the full-season completeness audit**; no max-ref-age, kept indefinitely | a tag certifies a complete season and pins its files for reproducible reads (`VERSION AS OF 'season-2026'`); a finished season that fails the audit fails the task instead of being tagged |
| Snapshot expiry | **7 days** (`expire_snapshots older_than now-7d, retain_last 1`); tagged snapshots are never expired | a week of time travel and rollback for ordinary commits |
| Failed audit branches | `audit-*` branches older than **7 days** are dropped before expiry | kept for inspection, then released so they stop pinning files |
| Orphan files | **3 days** (`remove_orphan_files older_than now-3d, prefix_listing => true`: lists through S3FileIO, since the image has no Hadoop `s3://` filesystem) | never sooner: a writer that is still running has uncommitted files that look exactly like orphans; Iceberg refuses intervals under 24 h |

Order: compact → tag → expire → orphans. Tagging after compaction pins the compacted files. Expiring before
the orphan sweep makes the files expiry deletes known deletions rather than orphans.

## Catalog: local now, production later

Locally the project keeps the **reference REST catalog** (`apache/iceberg-rest-fixture`): one container, SQLite
on a volume, no authentication. Every engine here speaks only the REST catalog protocol, so moving to a
production catalog changes connection settings, not code:

| Option | What it adds | When |
|---|---|---|
| **Apache Polaris** | auth (OAuth2 client credentials), role-based access per catalog/namespace/table, credential vending (short-lived S3 credentials per table), multiple catalogs | a shared platform with several teams or engines |
| **Lakekeeper** | the same REST protocol in a single Rust binary: auth (OIDC), fine-grained authorization, credential vending, a Postgres backend | a lighter self-hosted production catalog |
| **AWS Glue Data Catalog** | managed catalog, IAM for access, integrates with Athena, EMR, Redshift Spectrum; Glue exposes an Iceberg REST endpoint | **Phase 7 (Cloud)**: data in S3, catalog in Glue, no catalog server to run |

The catalog choice also moves credentials out of the engines. Today every container gets the RustFS keys.
Polaris, Lakekeeper and Glue hand each engine scoped, short-lived credentials for the tables it may access.

## Memory

Peaks from `docker stats` sampled every 1–3 s:

| Container | Limit | Peak | When |
|---|---:|---:|---|
| `iceberg-rest` (REST catalog) | 512 MB (heap 256 MB) | 248 MiB | during demos; about 100 MiB idle |
| `lakehouse`, PyIceberg loading a season | 2 GB | 438 MiB | the 2025 and 2026 loads |
| `lakehouse`, Spark demo steps | 2 GB | 1.2–1.45 GiB | engines, time travel, schema, WAP, rollback, partition |
| `lakehouse`, `demo maintenance` | 2 GB | 1.94 GiB | full compaction of 368 files plus deleting ~750 objects |
| `lakehouse`, a second full compaction | 2 GB | 1.60 GiB | 18 → 14 files |
| `rustfs` | — | 252 MiB | during the loads |

**Scheduled maintenance (Phase 6), per month:** the first real `lakehouse_maintenance` run compacted 2026-09
(8 files → 1) at a **1,190 MiB** peak, against 1.94 GiB for the whole-table rewrite below; with nothing to
compact, the Spark step's baseline is 830 MiB. See [orchestration.md](orchestration.md#verification-real-runs-2026-12-0708).

Spark's maintenance run came closest to its limit (the driver heap is 1 GB; the rest is JVM overhead, Python
and Arrow). It finished without being OOM-killed. A bigger table would compact per partition
(`where => 'game_date >= ...'`) rather than with `rewrite-all`. Nothing in the lakehouse profile runs
permanently except the 100–250 MiB catalog.

## Run it

```sh
docker compose up -d rustfs postgres create-buckets
docker compose --profile lakehouse build lakehouse
docker compose --profile lakehouse up -d iceberg-rest
L="docker compose --profile lakehouse run --rm lakehouse"

$L pipeline.lakehouse.load_iceberg --season 2025 --tag season-2025          # Silver -> Iceberg, a commit per day
$L pipeline.lakehouse.load_iceberg --start-date 2026-03-01 --end-date 2026-09-26
$L pipeline.lakehouse.wap --start-date 2026-09-27 --end-date 2026-09-27     # write-audit-publish; exit 1 if not published
$L pipeline.lakehouse.reconcile --season 2025 --season 2026                 # vs gold.fact_pitch; exit 1 on any difference
$L pipeline.lakehouse.demo engines        # then time-travel, schema, wap-fail, rollback, partition, maintenance
$L pipeline.lakehouse.demo inspect        # snapshots, refs, files per partition, bucket usage (read-only)
```

The demos change the table (the partition step leaves it partitioned by month; maintenance drops the tag), so
run them in the order above, on a table loaded as shown. To start over, purge the table:
`rest_catalog().purge_table("silver.pitches")` deletes its files too.

## Tests

[tests/test_lakehouse.py](../tests/test_lakehouse.py) runs in CI with no catalog server, object store or Spark.
PyIceberg's `SqlCatalog` keeps the catalog in a SQLite file under pytest's `tmp_path` and the table in a local
folder: the same table format, snapshots and branches. 13 tests cover:
- **Schema and layout:** the table schema equals Silver's columns, and partitioning is hidden.
- **Writes:** a Silver column the table lacks is refused; rewriting a day replaces only that day (and is
  delete + append in one commit); a date filter plans one file.
- **History:** time travel; an added column is metadata-only, and old snapshots keep their schema.
- **Audit and publish:** `gold_games` matches the Gold SQL; a branch write is invisible until published; a
  failing audit stays off main; a fast-forward that would drop a concurrent commit is refused.
- **Reconciliation:** the comparison, and the PyIceberg counts.

**Integration path (not in CI):** everything above against the real REST catalog and RustFS. Load a few days
with `load_iceberg`, then run `wap`, `reconcile` (it exits 1 on any difference) and `demo inspect`. That is what
produced this page. CI also builds the `lakehouse` image and validates the Compose profile.

## Limitations and choices

- **Staging Parquet remains.** `transform` writes Parquet that `wap` then stages into a branch. Writing the
  branch directly from `transform` would drop one copy; the Parquet staging keeps transform's contract and
  isolation logic unchanged and lets `run_wap` compare a rerun with main before branching.
- **First load is a bootstrap.** `run_wap` needs a snapshot on main to branch from; an empty table is loaded
  once with `load_iceberg` (it says so if you forget).
- **Test-grade catalog.** No auth, one node, SQLite (see [above](#catalog-local-now-production-later)). SQLite
  allows one writer: with the server's default pool of two connections, concurrent commits left the file
  locked (`SQLITE_BUSY`) until a restart, so the catalog runs with `CATALOG_CLIENTS=1`. A Postgres-backed
  catalog (Lakekeeper, Polaris) doesn't have this limit.
- **Two deleters of old metadata.json.** Both the REST server and PyIceberg apply
  `write.metadata.delete-after-commit`. The server deletes first, and PyIceberg logs a harmless "Failed to
  delete metadata file" warning.
- **Spark caches table metadata.** After a commit from another engine (PyIceberg), run `REFRESH TABLE` before
  Spark reads branches or snapshots it hasn't seen. `demo.py` does.
- **The sort order is declared, not applied, by PyIceberg 0.12.** Its writes don't sort. Spark's
  `rewrite_data_files(strategy => 'sort')` would apply it.
- **The table ends the demos partitioned by month** (spec 1), with 14 files, the `season-2025` tag dropped and
  one snapshot. Every later load and audit works on it (the final reload above).
