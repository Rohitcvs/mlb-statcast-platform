# Orchestration: Apache Airflow

The daily pipeline runs as an Airflow DAG. Airflow decides **when** each step runs, **which day** it works on,
what happens when a step **fails**, and it keeps the **history** of every run. The steps themselves are the same
Python and dbt commands as before, in the same Docker images: Airflow only orchestrates them.

- **Primary path:** the `statcast_daily` DAG (Airflow 3.4.0, LocalExecutor, `docker compose --profile orchestration`).
- **Fallback:** [scripts/run_daily.sh](../scripts/run_daily.sh). It runs the same steps in the same order, with
  the same "the gate always runs" rule, for when Airflow isn't running. It has no schedule, data intervals,
  retries, backfills, alerts, run metrics or lineage.

```sh
docker compose --profile orchestration --profile observability up -d   # Airflow UI http://localhost:8080 (airflow / airflow)
docker compose exec airflow-scheduler airflow dags unpause statcast_daily
scripts/backfill.sh 2026-09-21 2026-09-27              # reprocess game dates, one run at a time
```

## Concepts, using this pipeline

### DAG

A **DAG** (directed acyclic graph) is a pipeline definition: a set of tasks and the order between them, with no
loops. It's a Python file in `airflow/dags/`. The dag-processor parses these files continuously and stores the
result. It doesn't run anything: running happens when the scheduler creates a **DAG run**, one execution of the
DAG for one data interval (see below).

[`statcast_daily`](../airflow/dags/statcast_daily.py):

```text
migrate -> wait_for_final_games -> has_games -> bronze.extract -> silver.transform -> silver.publish
        -> gold.load -> gold.dbt_build -> quality_gate -> collect_states -> record_metrics -> finalize
```

| Task | Does | Image |
|---|---|---|
| `migrate` | applies pending SQL migrations (a no-op normally); `ops.*` must exist before callbacks write to it | jobs |
| `wait_for_final_games` | sensor: waits until every game of the day is final | (in Airflow) |
| `has_games` | short-circuit: an off day skips the work, the bookkeeping still runs | (in Airflow) |
| `bronze.extract` | Savant CSV and schedule for the day -> Bronze | jobs |
| `silver.transform` | contract, drift, typing, row rules -> staging Parquet + quarantine | jobs |
| `silver.publish` | write-audit-publish into Iceberg: audit branch, completeness checks, fast-forward main only on pass | jobs |
| `gold.load` | the day from **Iceberg main** -> `gold.fact_pitch` (+ games, players) | jobs |
| `gold.dbt_build` | `dbt-ol build`: models, contracts, data tests, plus OpenLineage events | dbt |
| `quality_gate` | `run_checks all`: completeness and volume through the game date, freshness | dbt |
| `collect_states`, `record_metrics` | every task's state -> one row of `ops.pipeline_runs` | (in Airflow), jobs |
| `finalize` | the run's verdict: fails if any task failed | (in Airflow) |

**Iceberg is the Silver of record.** `transform` still writes Parquet, but only as a staging area for
`silver.publish`. `gold.load` reads Iceberg's main branch (`load_postgres --source iceberg`, the new default), so
nothing reaches Gold that didn't pass the audit.

### Tasks and operators

An **operator** is a template for one kind of work: run a container, run SQL, call a Python function. A **task**
is an operator with its arguments, placed in a DAG. Three kinds appear here:

- **`PipelineContainer`** ([operators.py](../airflow/dags/statcast_common/operators.py)) is a subclass of the
  Docker provider's `DockerOperator`.
  - Each pipeline step runs in its own container from the project's images, so Airflow needs neither pandas,
    PyIceberg nor dbt. A step behaves identically under Airflow, under `run_daily.sh` and by hand.
  - The containers reach Docker through `docker-proxy`, a socket proxy that exposes only the container and
    image endpoints.
  - They join the Compose network, so they reach RustFS, PostgreSQL and the Iceberg catalog by name.
  - Passwords go through `private_environment`, which is never rendered in the UI.
- **`@task` functions** (the TaskFlow API) run small Python inside Airflow's worker: `collect_states` and `finalize`.
- **`ShortCircuitOperator`** (`has_games`) returns a boolean; `False` skips what follows.

### Scheduling and data intervals

A schedule says when runs happen. A **data interval** says what period of data a run is responsible for:

```python
schedule = CronDataIntervalTimetable("0 10 * * *", timezone="UTC")
```

- Every day at 10:00 UTC, a run starts for the interval that just ended:
  `[yesterday 10:00, today 10:00)`.
- The run that starts on 2026-09-28 at 10:00 has `data_interval_start = 2026-09-27 10:00`, so it loads game
  date **2026-09-27**: the games that finished overnight.
- Every task uses `{{ data_interval_start | ds }}` for its `--start-date` and `--end-date`. The DAG test
  asserts this.
- **Airflow 3 change:** a plain cron string such as `schedule="0 10 * * *"` now means a *trigger* timetable,
  whose runs have no interval (start = end). That's why the timetable is spelled out.
- The interval is a property of the run, not of the clock. A run for 2026-09-27 executed today, next week or in
  a backfill processes 2026-09-27, never "yesterday relative to now".
- `as_of` (the run's "today" for freshness) is `data_interval_end`.

**A manual trigger has no interval of its own.** `airflow dags trigger --logical-date 2026-09-21T10:00` creates
a run whose logical date says 09-21, but whose data interval Airflow 3 infers from the trigger time. During
verification that run processed 12-05 (the current interval). Historical days go through **backfill**, which
creates each run with its own interval.

### Retries and backoff

`default_args` gives every task 1 retry after 1 minute. `bronze.extract` talks to Baseball Savant over the
internet, so it gets more:

```python
retries=3, retry_delay=timedelta(seconds=30), retry_exponential_backoff=2.0, max_retry_delay=timedelta(minutes=10)
```

The waits grow 30 s → 60 s → 120 s (capped at 10 min), so a struggling server isn't hammered.
**Backoff counts every attempt the task instance ever had.** Airflow computes the delay from the absolute
`try_number`, which keeps growing when a run is cleared or a backfill reuses an existing run. In verification
the reused 09-27 run was on attempts 6 and 7, so both retries waited the 10-minute cap instead of 30 s and 60 s.
A fresh scheduled run starts at attempt 1 and gets the intended 30 s → 60 s → 120 s. The demo param
`fail_extract_attempts` avoids the same trap by counting attempts since the last clear
(`try_number - max_tries + retries`).

**Data failures fail fast; infrastructure failures get a retry.** A task can fail for two different reasons:

- **The data is wrong** (an ERROR check failed). A retry runs the same checks on the same data and fails the
  same way, only later. It should fail at once and alert.
- **Something around the task broke**: a crash, Docker trouble, or, on 2026-12-09, the task's API token
  expiring while the laptop slept ("Invalid auth token", HTTP 403). A retry a minute later usually just works.

The two are told apart by exit code:
- `run_checks` exits **3** (`DATA_FAILURE_EXIT`) when a check fails; a Python crash exits 1.
- `quality_gate` sets `fail_fast_exit_codes={3}`, `retries=1`, `retry_delay=1 min`.
- `PipelineContainer.execute` turns exit code 3 into `AirflowFailException`, the exception Airflow never
  retries. Every other failure keeps its own exception type, so the normal retry applies.

Tests in [test_dags.py](../tests/test_dags.py) cover both paths:
- exit 3 raises the no-retry exception;
- exit 1, a missing code and an API error stay retryable.

`silver.publish` keeps `retries=0`: an audit failure is always about the data.

### Idempotency

A task is **idempotent** if running it twice leaves the same result as running it once. Retries and backfills
depend on that. Every step replaces its day rather than adding to it:

| Step | Rerun of the same day |
|---|---|
| extract | overwrites the day's CSV; the watermark only moves forward |
| transform | overwrites the day's staging Parquet |
| publish (WAP) | **unchanged rows → no commit at all**: main keeps its snapshot id |
| load | upserts; deletes the day's pitches that are no longer in Silver |
| dbt build | rebuilds the marts from Gold (deterministic since the float4 fix) |

**The WAP unchanged-skip.** Before branching, `run_wap` compares the staged day with what main already holds,
sorted by the key. If every staged day is identical, nothing is written and the outcome is `unchanged`.
Without that check, a rerun would add a new snapshot with the same data on every backfill: harmless to readers,
but the table's history would grow with no-op commits, and "identical snapshots" couldn't be verified.

### Backfill and catchup

- **Catchup:** when a DAG is unpaused, should the scheduler create a run for every interval since `start_date`
  that never ran? `catchup=False` here. Enabling the DAG runs only the latest interval, so turning it on in
  December doesn't launch 250 runs.
- **Backfill:** reprocesses chosen history on purpose, with `airflow backfill create`. Use
  [scripts/backfill.sh](../scripts/backfill.sh) `START END` rather than typing it. The script:
  - takes **game dates** and checks them first: valid dates, start ≤ end, end in the past, at most 400 days;
  - always passes `--max-active-runs 1`;
  - passes a clean `--dag-run-conf` (no demo faults) unless you give your own;
  - extends the end to 23:59:59 of END's day, because a game date's run has logical date 10:00 UTC.
  - Other arguments, such as `--dry-run`, pass through.
- What `airflow backfill create` does:
  - It creates one run per interval in the range.
  - `--reprocess-behavior completed` reruns days that already succeeded.
  - **`--max-active-runs 1` is required.** A backfill has its own run limit (default 10) and ignores the DAG's
    `max_active_runs=1`. The first verification backfill ran six days at once; their Iceberg commits collided
    and the REST catalog answered HTTP 500 to the concurrent publishes. Worse, its SQLite file stayed locked
    (`SQLITE_BUSY`) afterwards, so even the next, sequential backfill failed every publish until the catalog
    was restarted with a single JDBC connection (`CATALOG_CLIENTS=1`). Main was never affected: each failed
    commit left it at its previous snapshot.

### Concurrency: why both `max_active_runs=1` and a pool

Two runs must never publish to Iceberg at the same time. The DAG uses two controls, because each one alone
leaves a gap:

| Control | Covers | Doesn't cover |
|---|---|---|
| `max_active_runs=1` on the DAG | scheduled and manually triggered runs: a second run waits until the first finishes | **backfill runs**, which have their own `--max-active-runs` (default 10), and **a scheduled run overlapping a backfill** (it happened during verification: the 12-07 scheduled run started while the backfill was running) |
| one-slot pool `statcast_writes` on `silver.publish`, `gold.load`, `gold.dbt_build` | every run of every kind: the pool is global, so at most one of these tasks runs at any moment | ordering between days (a later day may publish before an earlier one), which is harmless because each step replaces only its own day |

- **`max_active_runs=1`** keeps the simple case simple: runs go one after another, and a day's tasks see the
  state the previous day left.
- **The pool** is the guarantee. It's enforced by the scheduler at the task level, whatever started the run.
  Extract, transform, the sensor and the gate stay outside it: they write only their own day's files or
  append-only results, so they may overlap.
- A pool was chosen over `max_active_tis_per_dag=1` on each task because that limits each task separately:
  run A's publish and run B's dbt build could still overlap.
- Backfills should still use `--max-active-runs 1`. With the pool alone, the runs would interleave and queue
  on it, which is correct but slow and harder to read in the UI.

### Sensors

A **sensor** is a task that waits for a condition. `wait_for_final_games` asks the MLB schedule API whether every
game of the day is final (postponed and cancelled games count as done).

- `mode="reschedule"`: between checks the sensor gives up its worker slot and Airflow re-queues it 30 minutes
  later, instead of sleeping in a slot.
- `timeout=12h`: a game still unfinished after that fails the sensor.
- The sensor's XCom value (games played) feeds `has_games`.

### Task groups

A **TaskGroup** is visual and naming structure: `bronze`, `silver`, `gold` in the UI, with task ids such as
`silver.publish`. It doesn't change execution.

### Trigger rules: the gate always runs

A task's **trigger rule** decides when it runs given its upstream tasks' states. The default, `all_success`,
means an upstream failure marks downstream tasks `upstream_failed` and skips them. That's right for the data
steps: no load after a failed audit. The last four tasks use `all_done` (run once upstream finished, whatever the
outcome):

- `quality_gate` runs even when extract failed, like `run_daily.sh`'s final `dq all`. It records that the data
  is now behind.
- `collect_states` and `record_metrics` record the run's metrics even for a failed run.
- `finalize` gives the verdict. **Airflow judges a run by its last tasks only**, so without it a run whose
  extract failed would end green (its last tasks succeeded). `finalize` reads every task's state and fails if
  any task is `failed` or `upstream_failed`.

On an off day, `has_games` returns `False` and the data steps are **skipped**, not failed.
`ignore_downstream_trigger_rules=False` lets the `all_done` tasks still run, and the run ends green.

**The gate checks through the run's game date.** `quality_gate` passes `--end-date <game date>`, so completeness
covers every scheduled game from opening day through this run's day.
- Without it, completeness only checked days already in Gold, and a whole missing day was left to the
  season-aware freshness check, which skips the off-season.
- Verification found this: an off-season run with 7 days missing at the end of the season passed the gate.
  After the change the same run failed it, with exactly those 7 days.

### Callbacks

A **callback** is a function Airflow calls when something happens to a task. Callbacks run after the task's own
work and must never raise ([callbacks.py](../airflow/dags/statcast_common/callbacks.py)):

| Callback | Does |
|---|---|
| `on_failure_callback` | a row in `ops.task_events` (state `failed`, error, try number), plus a JSON POST to `ALERT_WEBHOOK_URL` |
| `on_retry_callback` | a row with state `up_for_retry`: a failure that a retry then fixed is still worth seeing |
| `on_success_callback` | a row with state `success` (task durations for the dashboard) |

- **The webhook URL comes only from `.env`.** The default is the local `alert-sink` service, which prints and
  keeps what it receives. Point it at Slack, Teams or PagerDuty by setting `ALERT_WEBHOOK_URL`.
- **No URL means no POST.** An unreachable webhook is logged and doesn't change the task's outcome.
- **Where the rows go:** the callbacks write to the project database (connection `statcast_db`), not to Airflow's
  metadata database. In Airflow 3, tasks may not touch the metadata database directly.

### SLAs and deadlines

Airflow 2's task SLAs are gone in Airflow 3. Their replacement, **Deadline Alerts** (experimental since 3.1),
attaches a deadline to the DAG run:

```python
deadline = DeadlineAlert(
    reference=DeadlineReference.DAGRUN_QUEUED_AT,
    interval=timedelta(hours=2),
    callback=SyncCallback(callbacks.deadline_missed),
)
```

If a run hasn't finished 2 hours after it was queued, `deadline_missed` posts a `deadline_missed` alert to the
webhook. The run itself continues. A deadline is a "this is late" signal, not a timeout. Timeouts are
per task (`execution_timeout=45 min`, the sensor's 12 h).

### The maintenance DAG

[`lakehouse_maintenance`](../airflow/dags/lakehouse_maintenance.py) runs weekly (Mondays 06:00 UTC, before the
daily run) in the lakehouse (Spark) image:

```text
iceberg.compact -> iceberg.tag_seasons -> iceberg.expire_snapshots -> iceberg.remove_orphans
```

The policy and the order are in [iceberg.md](iceberg.md#maintenance-policy). Each step prints a JSON summary as
its last line, which becomes the task's XCom.

## Components (LocalExecutor)

| Service | Role | Memory limit |
|---|---|---:|
| `airflow-apiserver` | UI and REST API; the execution API that tasks report to | 1 GB |
| `airflow-scheduler` | creates runs, queues tasks; the **LocalExecutor** runs them as processes inside it | 1.5 GB |
| `airflow-dag-processor` | parses the DAG files | 512 MB |
| `airflow-init` | one-shot: migrates the metadata DB, creates the admin user | — |
| `docker-proxy` | restricted Docker API for DockerOperator | 64 MB |
| `create-databases` | one-shot: `airflow` and `marquez` databases and roles, the read-only `grafana_reader` | — |

- **Executors.** The LocalExecutor runs tasks as subprocesses of the scheduler: no Celery, no Redis, no workers.
  That's enough for one machine. The heavy work happens in the task containers anyway, which Docker runs next
  to Airflow, not inside it.
- **Metadata database.** Airflow keeps it in this project's PostgreSQL (database `airflow`, role `airflow`),
  next to `statcast`.
- **Profiles.** Compose profiles let you start only what you need:
  - `docker compose up -d` starts storage only.
  - `--profile orchestration` adds Airflow (and the Iceberg catalog it needs).
  - `--profile observability` adds Marquez and Grafana.

## Verification (real runs, 2026-12-07/08)

Setup: game dates 2026-09-21..27 (the last week of the 2026 season) were deleted from Iceberg main and Gold
(26,303 rows), leaving both at 1,403,016 rows. Streaming stack stopped.

**1. A full daily run (game date 2026-09-21).** All 12 tasks succeeded:

| Task | Duration |
|---|---:|
| migrate, sensor, has_games | 4 s, <1 s, 1 s |
| bronze.extract | 8 s |
| silver.transform | 8 s |
| silver.publish (WAP: branch, 5 checks, fast-forward) | 12 s |
| gold.load (from Iceberg main) | 8 s |
| gold.dbt_build (dbt-ol build) | 83 s |
| quality_gate | 11 s |

The day holds 798 pitches in Bronze, Iceberg main and Gold. A DuckDB reconciliation of Iceberg with Gold for
2026: 691,287 pitches in 2,342 games on both sides, **0 games differ**.

**2. Backfill 09-21..27, twice** (`--max-active-runs 1`):

| | Pass A | Pass B |
|---|---|---|
| runs | 7 success | 7 success |
| WAP outcome | 6 published (09-21 unchanged) | 7 unchanged |
| Iceberg main snapshot after | `1686931643882581295` | `1686931643882581295` |
| snapshots in history / refs | 10 / main | 10 / main |
| Iceberg rows / games | 1,429,319 / 4,859 | 1,429,319 / 4,859 |
| Gold rows / games | 1,429,319 / 4,859 | 1,429,319 / 4,859 |
| per day (Bronze = Iceberg = Gold) | 798, 4,490, 4,624, 3,555, 4,956, 3,952, 3,928 | identical |
| marts rows | 662 / 1 / 4,087 / 868 / 30 | identical; md5 of pitcher, hitter and arsenal marts identical |
| run time per day | 76–120 s | 62–72 s |

Pass A restored exactly the pre-deletion baseline (1,429,319 pitches, 4,859 games).

Two problems found on the way, both fixed:
- The first attempt ran the days concurrently, and the catalog locked up (see
  [Backfill](#backfill-and-catchup) and [Concurrency](#concurrency-why-both-max_active_runs1-and-a-pool)).
- The quality gate ignored whole missing days (see [Trigger rules](#trigger-rules-the-gate-always-runs)).

**3. Failure handling.**

- **Extract fails, retries, succeeds** (09-27, `fail_extract_attempts=2`). Attempts 1 and 2 failed and were
  recorded as `up_for_retry` (no alert). Attempt 3 succeeded and the run ended green, with main unchanged.
  The retries waited 10 min each, not 30 s / 60 s (see [Retries](#retries-and-backoff): a reused run's
  `try_number` was already 6).
- **Bad load** (09-26, `inject_bad_load=true`):
  - The game 822678 was cut from 308 to 154 pitches before the audit.
  - `completeness.final_score` failed on the audit branch: "1 game(s) end with a different score than the
    official one". WAP logged "NOT published, main unchanged". Main stayed at `1686931643882581295`, with 3,952
    rows for the day.
  - `gold.load` and `gold.dbt_build` became `upstream_failed`, so Gold kept its correct 3,952 rows.
  - The quality gate on Gold passed (916 checks), correctly: the bad data never reached Gold. The run still
    failed through `finalize`.
  - `ops.task_events` holds `silver.publish` and `finalize` as failed with `alert_sent = true`, and the
    alert sink received both `task_failed` alerts within a second.
  - The branch `audit-2026-09-26` is kept for inspection.
- **Stale data**: the off-season run after the deletion failed its gate with `completeness.missing_games` on
  exactly 2026-09-21..27; failures recorded and alerted. The freshness alert is in
  [observability.md](observability.md#verification-results).
- **A Docker Desktop outage** in the middle of pass A killed a running `dbt_build`. After Docker came back, the
  containers restarted (`restart: unless-stopped`). The scheduler detected the lost task by its missing
  heartbeat, retried it, and the backfill continued without intervention.

**Gotcha found:** a backfill that reuses an existing run keeps that run's conf. Re-running 09-26 without
`--dag-run-conf` injected the bad load again (and the audit stopped it again). `scripts/backfill.sh` now always
passes a clean conf unless you give one.

**Maintenance DAG (real run).**

| Step | Result | Peak memory |
|---|---|---:|
| compact | 2026-09: 8 files → 1; 10 manifests → 1 | 1,190 MiB |
| tag_seasons | `season-2025` (2,430 games audited) and `season-2026` (2,429) at snapshot `8921586362057696066` | 611 MiB |
| expire_snapshots | nothing older than 7 days yet; 16 snapshots kept | 915 MiB |
| remove_orphans | first run failed: Spark had no Hadoop `s3://` filesystem; fixed with `prefix_listing => true` (lists through S3FileIO); then 0 orphans older than 3 days | 734 MiB |

Per-month compaction peaked at 1.19 GiB, against 1.94 GiB for the whole-table rewrite in Phase 5.

## Tests

- [tests/test_dags.py](../tests/test_dags.py) parses the DAG folder with Airflow's `DagBag`, as the dag-processor
  does. It checks:
  - both DAGs import with no errors and have no cycles;
  - the daily chain is exactly the order above;
  - `catchup=False`, `max_active_runs=1` and a data-interval timetable;
  - `all_done` on the gate, metrics and verdict, and `all_success` on the data steps;
  - extract retries with backoff, and no retries on the audit and the gate;
  - every task has the failure callback;
  - every step uses the run's own game date.
- CI runs these in a separate `airflow` job that installs `apache-airflow==3.4.0` with its official constraints
  file and the image's provider versions. Elsewhere they skip.
- No scheduler, database or Docker is needed.
- [tests/test_observability.py](../tests/test_observability.py) covers the callbacks (payload, no URL, unreachable
  URL), the sensor's `day_status`, the run-metric functions and the maintenance helpers.
- [tests/test_lakehouse.py](../tests/test_lakehouse.py) covers `run_wap`'s three outcomes: published, unchanged,
  and failed with main untouched.
