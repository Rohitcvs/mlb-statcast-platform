# Observability: metrics, alerts and lineage

Three questions, three tools:

| Question | Answer from | Where |
|---|---|---|
| Did last night's run work, and is the data current? | per-run **metrics** in `ops.pipeline_runs`, a **dashboard**, a **freshness alert** | Grafana http://localhost:3000 |
| What went wrong in a task? | that task's **log** | Airflow UI http://localhost:8080 |
| Where does this table's data come from, and what breaks if this step fails? | **lineage** from OpenLineage events | Marquez http://localhost:3001 |

```sh
docker compose --profile observability up -d        # Marquez (API :5000, UI :3001), Grafana (:3000, admin / admin)
docker compose --profile orchestration up -d        # Airflow, whose runs produce the metrics and lineage
```

## Concepts

### Metrics vs logs

- **A log line** says what happened inside one task, in words, for a person debugging that task:
  `WAP 2026-09-26..2026-09-26: 3952 pitches written to audit-2026-09-26; 39 checks, 1 ERROR failures`.
  Logs are rich, unstructured and per run. Comparing a thousand of them means parsing text.
- **A metric** is a number with a timestamp, recorded the same way every run: `silver_rows = 3952` at
  2026-12-07 03:41. Metrics are narrow and structured, so they can be charted over time, compared across runs
  and alerted on.

The pipeline writes both. Each task's log stays in Airflow. The `record_metrics` task then writes **one row per
DAG run** to `ops.pipeline_runs` ([sql/010_create_ops.sql](../sql/010_create_ops.sql)):

| Column(s) | Meaning |
|---|---|
| `game_date`, `as_of`, `run_type` | the run's data interval (as_of = its end) and how it was started (scheduled, backfill, manual) |
| `status`, `failed_tasks`, `duration_s` | the verdict, which tasks failed, wall time since the run started |
| `bronze_rows`, `silver_rows`, `gold_rows` | the day's pitches in each layer (Bronze CSV, Iceberg main, `gold.fact_pitch`) |
| `marts_rows` | rows across the dbt marts (season-wide tables) |
| `iceberg_snapshot_id` | main's snapshot after the run: unchanged across an idempotent rerun |
| `newest_game_date_silver`, `newest_game_date_gold`, `expected_game_date`, `freshness_lag_game_dates` | freshness, below |
| `checks_pass`, `checks_warn`, `checks_fail`, `dq_run_id` | the quality gate's results (`dq.check_results`) |

The callbacks add **one row per task attempt** to `ops.task_events` (success, retry, failure, error text,
whether an alert was sent). These metrics come from the data and the pipeline's own bookkeeping. Airflow's
StatsD/Prometheus metrics would need two more services. The dashboard reads the few Airflow numbers it needs
(DAG run states, task durations) straight from Airflow's metadata database through a read-only role. That's
cheap and good enough on one machine.

### Freshness in game dates

"Is the data current?" is counted in **game dates**, like the data-quality freshness check, so an off day or the
All-Star break never looks stale:

```text
expected = the newest scheduled game date before as_of          (from the season schedule in Bronze)
newest   = the older of the newest game_date in Iceberg main and in gold.fact_pitch
lag      = scheduled game dates after `newest`, up to `expected`
```

The view `ops.freshness` turns that into one number, `stale_game_dates`:
- it reads the run with the **newest `as_of`**, the latest point in time anything was checked;
- stale = that run's lag (> 0), or, in season, **no run at all for 36 hours** (the pipeline stopped).

Why the newest `as_of` and not the newest run: a backfill of an old day records a run whose `as_of` is in the
past. Using the newest run would let that backfill hide a gap at the head of the data. The gap clears only when
the newest interval is rerun successfully.

### The freshness alert

Grafana's alerting, provisioned from
[observability/grafana/provisioning/alerting/freshness.yml](../observability/grafana/provisioning/alerting/freshness.yml):

- every minute: `SELECT stale_game_dates FROM ops.freshness` → reduce (last) → threshold `> 0`;
- **firing** sends a webhook notification and **resolved** sends another when it clears;
- "no data" (no run recorded yet) counts as OK;
- a query error counts as an error state, which also notifies. That's how a missing `ops` schema showed up at
  first start, before the `migrate` task had run.

The contact point's URL is `${ALERT_WEBHOOK_URL}` from `.env`, the same variable the Airflow failure callbacks
use. By default it's the local `alert-sink` service (`curl localhost:8099` lists what it received).

### Dashboard

[observability/grafana/dashboards/pipeline.json](../observability/grafana/dashboards/pipeline.json) is provisioned
into the "Statcast" folder at startup. It's generated, and reviewed as code. Panels:

- last run status, stale game dates, newest vs expected game date, the last gate's pass/warn/fail counts;
- rows per layer by game date (Bronze, Iceberg, Gold side by side: equal bars mean nothing was lost);
- run duration and check failures over time; marts rows and freshness lag over time;
- recent runs; task failures and retries (from the callbacks); data-quality checks not passing (`dq.latest`);
- Airflow DAG runs by state and task durations (from Airflow's metadata DB).

Both datasources use `grafana_reader`, a role with `pg_read_all_data` only, so a dashboard can't change data.

### Lineage

**Lineage** is the graph of which jobs read and write which datasets. It answers "where did this number come
from?" (upstream) and "what breaks if this step fails?" (downstream) without reading code.

### OpenLineage events

**OpenLineage** is an open standard for reporting lineage. Each time a job runs, it emits **run events**, JSON
documents POSTed to a lineage backend:

```text
eventType: START | RUNNING | COMPLETE | FAIL | ABORT
run:       { runId, facets: { parent: {job, run}, root: {...}, ... } }
job:       { namespace: "statcast", name: "statcast_daily.gold.load" }
inputs:    [ { namespace: "s3://lakehouse", name: "silver/pitches" }, ... ]
outputs:   [ { namespace: "postgres://postgres:5432", name: "statcast.gold.fact_pitch" }, ... ]
```

- **Datasets** are identified by a namespace (where they live) and a name. Two producers that name a dataset
  the same way join the graph at that dataset.
- **Facets** are optional typed extras: schema, SQL, parent run, error message, row counts.

**Marquez** is the reference OpenLineage backend: it stores events in PostgreSQL (database `marquez`) and serves
the graph through an API and a UI.

Two producers here:

1. **Airflow** (the OpenLineage provider, configured with `AIRFLOW__OPENLINEAGE__TRANSPORT`) emits START and
   COMPLETE/FAIL for every task.
   - A DockerOperator can't know what its container reads, so `PipelineContainer` declares inputs and outputs per
     task (`inputs=[lineage.ICEBERG_PITCHES]`, ...) and returns them from the provider's
     `get_openlineage_facets_on_*` methods.
   - The dataset names are defined once in
     [lineage.py](../airflow/dags/statcast_common/lineage.py). They follow OpenLineage's naming spec:
     `s3://<bucket>` + path, and `postgres://<host>:<port>` + `database.schema.table`.
2. **dbt** runs as `dbt-ol build` (from `openlineage-dbt`).
   - After the build it reads dbt's manifest and run results and emits a START/COMPLETE pair per model and test,
     with each model's SQL, schema and inputs.
   - It names Postgres tables with the same `postgres://postgres:5432` + `statcast.<schema>.<table>` convention,
     so `statcast.gold.fact_pitch` written by the Airflow task is the same dataset the dbt staging model reads.
   - The DAG passes `OPENLINEAGE_PARENT_ID` (the Airflow task's run), so dbt's events nest under
     `statcast_daily.gold.dbt_build` in Marquez.

Callbacks use a plain DB-API connection rather than `PostgresHook.run()`. `run()` reports each statement to
OpenLineage as a SQL job, which added a bookkeeping job per task to the graph.

## Verification results

Real runs on 2026-12-07/08 (the runs in [orchestration.md](orchestration.md#verification-real-runs-2026-12-0708)).

### Lineage (Marquez)

The graph from `s3://bronze` downstream, exported from Marquez's API
(`/api/v1/lineage?nodeId=dataset:s3://bronze:statcast&depth=40`) into
[lineage/statcast_lineage.json](lineage/statcast_lineage.json). It has **21 datasets, 22 jobs and 66 edges**
(dbt data-test jobs omitted). Airflow tasks and dbt models meet at the `gold.*` tables:

```mermaid
flowchart LR
    n0[("pg: dq.check_results")]
    n1[("pg: gold.dim_game")]
    n2[("pg: gold.dim_player")]
    n3[("pg: gold.fact_pitch")]
    n4[("pg: intermediate.int_batted_balls")]
    n5[("pg: intermediate.int_pitches")]
    n6[("pg: intermediate.int_plate_appearances")]
    n7[("pg: intermediate.int_woba_weights")]
    n8[("pg: marts.mart_hitter_season")]
    n9[("pg: marts.mart_league_season")]
    n10[("pg: marts.mart_pitch_arsenal")]
    n11[("pg: marts.mart_pitcher_season")]
    n12[("pg: marts.mart_team_season")]
    n13[("pg: ops.pipeline_runs")]
    n14[("pg: staging.stg_games")]
    n15[("pg: staging.stg_pitches")]
    n16[("pg: staging.stg_players")]
    n17[("s3 bronze: schedule")]
    n18[("s3 bronze: statcast")]
    n19[("s3 lakehouse: silver/pitches")]
    n20[("s3 silver: statcast")]
    n21["dbt: int_batted_balls"]
    n22["dbt: int_pitches"]
    n23["dbt: int_plate_appearances"]
    n24["dbt: int_woba_weights"]
    n25["dbt: mart_hitter_season"]
    n26["dbt: mart_league_season"]
    n27["dbt: mart_pitch_arsenal"]
    n28["dbt: mart_pitcher_season"]
    n29["dbt: mart_team_season"]
    n30["dbt: stg_games"]
    n31["dbt: stg_pitches"]
    n32["dbt: stg_players"]
    n33["lakehouse_maintenance.iceberg.compact"]
    n34["lakehouse_maintenance.iceberg.expire_snapshots"]
    n35["lakehouse_maintenance.iceberg.remove_orphans"]
    n36["lakehouse_maintenance.iceberg.tag_seasons"]
    n37["airflow: bronze.extract"]
    n38["airflow: gold.load"]
    n39["airflow: quality_gate"]
    n40["airflow: record_metrics"]
    n41["airflow: silver.publish"]
    n42["airflow: silver.transform"]
    n0 --> n40
    n1 --> n30
    n1 --> n39
    n2 --> n32
    n3 --> n31
    n3 --> n39
    n3 --> n40
    n4 --> n25
    n4 --> n26
    n4 --> n28
    n5 --> n21
    n5 --> n23
    n5 --> n26
    n5 --> n27
    n5 --> n28
    n5 --> n29
    n6 --> n25
    n6 --> n26
    n6 --> n28
    n6 --> n29
    n7 --> n23
    n9 --> n28
    n9 --> n29
    n14 --> n22
    n15 --> n22
    n15 --> n24
    n16 --> n25
    n16 --> n27
    n16 --> n28
    n17 --> n38
    n17 --> n39
    n17 --> n41
    n18 --> n42
    n19 --> n33
    n19 --> n34
    n19 --> n35
    n19 --> n36
    n19 --> n38
    n19 --> n40
    n20 --> n41
    n21 --> n4
    n22 --> n5
    n23 --> n6
    n24 --> n7
    n25 --> n8
    n26 --> n9
    n27 --> n10
    n28 --> n11
    n29 --> n12
    n30 --> n14
    n31 --> n15
    n32 --> n16
    n33 --> n19
    n34 --> n19
    n35 --> n19
    n36 --> n19
    n37 --> n17
    n37 --> n18
    n38 --> n1
    n38 --> n2
    n38 --> n3
    n39 --> n0
    n40 --> n13
    n41 --> n19
    n42 --> n0
    n42 --> n20
```

- Bronze → staging → **Iceberg `silver/pitches`** → `gold.*` comes from Airflow tasks: declared datasets.
- `gold.*` → `staging` → `intermediate` → `marts` comes from `dbt-ol`: model SQL, parsed by dbt.
- They join because both name the tables `postgres://postgres:5432` / `statcast.<schema>.<table>`.
- The maintenance DAG's four jobs read and write `s3://lakehouse/silver/pitches`.
- In the Marquez UI (http://localhost:3001, namespace `statcast`) the same graph is clickable. Each dbt model
  job is nested under the `statcast_daily.gold.dbt_build` run that started it.

### Dashboard (Grafana)

All 12 panels of the provisioned dashboard, run through Grafana's own query API, return the runs above:

| Panel | Returned |
|---|---|
| Last run | `failed`, game date 2026-09-26 (the bad-load run, before its clean rerun) |
| Stale game dates | 0, `fresh` |
| Newest data / expected | 2026-09-27 / 2026-09-27 |
| Checks in the last gate | 916 pass, 0 warn, 0 fail |
| Rows per layer by game date | 9 dates; Bronze = Iceberg = Gold on every one (798 … 3,928) |
| Run duration and checks / marts rows and lag over time | 39 runs each |
| Recent runs, task failures and retries | 30 rows each, including the injected failures |
| Data-quality checks not passing | 2 (long-standing 2025 volume warnings) |
| Airflow DAG runs by state, task durations | both DAGs; 16 tasks |

### Freshness alert

| When (UTC) | What |
|---|---|
| 12-07 03:11 | `DatasourceError` notification: Grafana started before the `migrate` task had created `ops` |
| 12-07 03:17 | the first scheduled run (off day 12-05) records lag = 7 game dates (expected 09-27, newest 09-20) |
| 12-07 03:18:30 | rule → **Alerting**; 03:18:40 the webhook receives `[FIRING:1] Statcast data is stale` |
| 12-07 → 12-08 | backfill passes A and B fill 09-21..27; the alert keeps firing, correctly, because the newest interval (12-07) still says 6 missing |
| 12-08 00:23:30 | re-sent after the Docker restart emptied the in-memory alert sink |
| 12-08 ~00:42 | the newest interval is rerun: lag 0, `ops.freshness` = `fresh` |
| 12-08 00:43:42 | rule → Normal; the webhook receives `[RESOLVED] Statcast data is stale` |

The Deadline Alert also fired: 6 `deadline_missed` notifications for backfill runs queued before the Docker
outage and finished more than 2 hours later. Its payload first came with empty run ids: Airflow 3.4 passes
the DAG run as a JSON dict. That's fixed and covered by a test.

## Memory

Docker Desktop: 8 GB, 16 CPUs; streaming stack stopped. Long-running services, peak `docker stats` over about
22 hours of runs (sampled every ~3 s), against their limits:

| Service | Peak | Idle | Limit |
|---|---:|---:|---:|
| airflow-scheduler (LocalExecutor, task processes inside) | 975 MiB | 454 MiB | 1.5 GB |
| postgres (statcast + airflow + marquez DBs; dbt's SQL runs here) | 935 MiB | 879 MiB | — |
| rustfs | 408 MiB | 242 MiB | — |
| airflow-apiserver | 364 MiB | 333 MiB | 1 GB |
| airflow-dag-processor | 364 MiB | 235 MiB | 512 MB |
| marquez | 328 MiB | 304 MiB | 768 MB |
| grafana | 268 MiB | 188 MiB | 384 MB |
| iceberg-rest | 196 MiB | 191 MiB | 512 MB |
| docker-proxy, marquez-web, alert-sink | 34, 37, 23 MiB | | 64, 256, 64 MB |
| **whole stack** | | **2.9 GiB** | |

Pipeline steps for one game date (2026-09-26), exact peaks from the container's cgroup counter
(`/sys/fs/cgroup/memory.peak`, read as each container's last act; sampling misses most of these
short-lived containers):

| Step | Peak | Limit |
|---|---:|---:|
| extract | 74 MiB | 1 GB |
| transform | 120 MiB | 1 GB |
| wap (write-audit-publish) | 331 MiB | 1 GB |
| load (from Iceberg) | 310 MiB | 1 GB |
| dbt build | 129 MiB | 1 GB |
| quality gate | 64 MiB | 1 GB |
| maintenance: compact (one month, real run, sampled) | 1,190 MiB | 2 GB |
| maintenance: compact with nothing to do (Spark baseline) | 830 MiB | 2 GB |

With `max_active_runs=1` and the pool, at most one heavy step runs at a time. The peak of the whole stack is
therefore about idle (2.9 GiB) plus one step (≤ 1.2 GiB): **about 4 GiB of the 8 GB**.

Profiles let you start only what you need:
- storage only: `docker compose up -d`, about 1.1 GiB (Postgres and RustFS);
- `--profile orchestration` adds Airflow and the catalog, about 1.2 GiB idle;
- `--profile observability` adds Marquez and Grafana, about 0.5 GiB idle.

Task containers are named `<dag>.<task>.<task instance id>` (for example
`statcast_daily.silver.publish.01a24e83-…`), so `docker ps` and `docker stats` show which step is running.
