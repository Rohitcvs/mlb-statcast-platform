# MLB Statcast Data Platform

[![CI](https://github.com/Rohitcvs/mlb-statcast-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Rohitcvs/mlb-statcast-platform/actions/workflows/ci.yml)
[![Terraform](https://github.com/Rohitcvs/mlb-statcast-platform/actions/workflows/terraform.yml/badge.svg)](https://github.com/Rohitcvs/mlb-statcast-platform/actions/workflows/terraform.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A batch data platform for every pitch of the 2025 and 2026 MLB regular seasons. It downloads Baseball Savant's
pitch-level export politely, one day at a time, into Bronze/Silver layers in S3-compatible storage, then loads a
PostgreSQL star schema with idempotent upserts. dbt computes sabermetrics (wOBA, xwOBA, FIP, whiff%, barrels),
validated player by player against Savant's own leaderboards. A versioned data contract, schema-drift detection,
completeness against the MLB schedule, volume and season-aware freshness checks guard every layer. A broken day
is isolated while the good days flow, and a final gate marks the run failed. Finished games can also be
replayed live through Kafka into Spark Structured Streaming, which raises velocity-drop alerts from season
baselines with exactly-once results across a crash. Silver of record is an Apache Iceberg table, read by Spark,
DuckDB and PyIceberg alike, where each day is published through write-audit-publish on a branch. Airflow runs
the pipeline one game date per data interval, with retries, backfills, a quality gate and failure alerts; every
run writes its metrics to PostgreSQL for a Grafana dashboard and a freshness alert, and OpenLineage events from
Airflow and dbt draw the lineage graph in Marquez. A Streamlit dashboard shows it all: pitchers, hitters,
leaderboards, the live stream and the pipeline's health, every number read straight from a dbt mart.

## Architecture

```mermaid
flowchart LR
    SAV[Baseball Savant<br/>CSV per game date] --> EX[extract]
    MLB[MLB Stats API<br/>schedule · people] --> EX
    EX --> B[(Bronze<br/>raw CSV)]
    B --> TR[transform<br/>contract + drift · types<br/>dedupe · row rules]
    TR --> ST[(staging<br/>Parquet)]
    TR --> Q[(quarantine<br/>rows · isolated days)]
    ST --> WAP[publish<br/>audit branch → main]
    WAP --> S[(Silver of record<br/>Iceberg main)]
    S --> LD[load<br/>migrations · upserts]
    MLB --> LD
    LD --> G[(Gold<br/>fact_pitch · dim_player · dim_game)]
    G --> DBT[dbt<br/>staging → intermediate → marts]
    G --> DQ[dq all<br/>completeness · volume · freshness]
    MLB -.->|source of truth| DQ
    TR --> R[(dq.check_results)]
    DBT --> R
    DQ --> R
```

Bronze and the Iceberg table live in RustFS (S3 API). Gold, the marts, the data-quality history and the run
metrics live in PostgreSQL 17. Airflow schedules the chain above once per game date and runs every step in the
project's own images; Grafana and Marquez watch it ([orchestration](docs/orchestration.md),
[observability](docs/observability.md)).

## Key results

| | 2025 | 2026 |
|---|---:|---:|
| Pitches in Bronze / Gold | 712,528 / 712,527 | 716,792 / 716,792 |
| Games (all reconciled to the official final score) | 2,430 | 2,429 |
| Game dates passing the data contract | 184 / 184 | 184 / 184 |

- **Matches Savant:** plate appearances for all 246 hitters Savant lists, and K%, BB%, HR and batters faced for
  all 46 pitchers. Innings pitched match for 45 of 46. The mean wOBA gap is .0010 and xwOBA .0009. Pitch counts
  match for all 795 pitcher pitch types and whiff% for 792 (the rest within 0.1 pp); validating against Savant
  decided whether foul tips count as whiffs.
  [More](docs/savant-validation.md)
- **Out-of-sample thresholds:** volume thresholds measured on 2025 only flag **0 of 2,429** 2026 games and
  **0 of 184** days. The one 2025 game outside its own range is a rain-shortened 5½-inning game, which is real
  baseball. [More](docs/data-quality.md#thresholds-and-how-they-were-measured-out-of-sample)
- **Isolation demo:** a day with a renamed required column is skipped, the other days in the same run load, and
  the run still exits 1. [More](docs/failure-demos.md)
- **Streaming:** three concurrent games were replayed through Kafka and Spark, with the job SIGKILLed in the
  middle of a micro-batch. They match Gold's thrown pitches exactly (855 = 859 minus 4 flagged automatic pitches),
  and the windows equal an independent recomputation. Late events land in exactly the predicted windows, state
  is dropped when the day closes, and Strider's velocity drop raised an alert. [More](docs/streaming.md)
- **Lakehouse (Iceberg):**
  - The table holds both seasons and matches Gold game by game (1,429,319 pitches, 0 of 4,859 games differ),
    read through DuckDB and through PyIceberg.
  - Spark, DuckDB and PyIceberg return identical aggregates on it.
  - A day cut short on an audit branch failed the final-score check and never reached main; a clean day was
    fast-forwarded.
  - Adding and renaming columns rewrote 0 of 368 files.
  - Compaction and snapshot expiry took the bucket from 1,220 objects (111 MB) to 38 (64 MB).

  [More](docs/iceberg.md)
- **Orchestration (Airflow):**
  - A full daily run for 2026-09-21 took about 2.5 min, and Iceberg, Gold and DuckDB's read of Iceberg agree
    (0 of 2,342 games differ).
  - A 7-day backfill run twice: the second pass left the Iceberg snapshot id, all row counts and the marts
    (md5) identical, and restored exactly the pre-deletion 1,429,319 pitches.
  - An extract failing twice was retried and succeeded.
  - A game cut in half failed the audit on its branch: main unchanged, Gold untouched, failure recorded and
    alerted.
  - Weekly maintenance compacted a month (8 files → 1, 1.19 GiB peak) and tagged `season-2025` and
    `season-2026` after auditing every game.

  [More](docs/orchestration.md#verification-real-runs-2026-12-0708)
- **Observability:**
  - OpenLineage from Airflow and dbt joins into one Marquez graph, Bronze → Iceberg → Gold → marts (21
    datasets, 22 jobs).
  - The freshness alert fired on 7 missing game dates and resolved after the backfill and a rerun of the
    newest interval.
  - The whole stack idles at 2.9 GiB.

  [More](docs/observability.md#verification-results)
- **Bugs found by the checks:**
  - A cancelled game counted as played.
  - A float4 `sum()` made the marts depend on row order. Two seasons in Gold now produce byte-identical 2026 marts.

## Dashboard

`docker compose --profile dashboard up -d`, then http://localhost:8501. Five pages read the marts, stream tables
and pipeline metrics as a read-only role, with cached queries. Spot-checks of 5 pitchers and 5 hitters matched
the marts on 266 of 266 values. A cached page renders in 70–125 ms of script time, and the container peaks at
173 MiB. [More](docs/dashboard.md)

| Pitcher | Data health |
|---|---|
| ![Pitcher page](docs/dashboard/pitcher.png) | ![Data health page](docs/dashboard/health.png) |

## AWS

Terraform ([infra/terraform](infra/terraform)) builds a pay-per-use lakehouse on AWS:
- S3 buckets with encryption, versioning and lifecycle rules, plus remote state with locking.
- A Glue Data Catalog database for Iceberg, and an Athena workgroup.
- Least-privilege pipeline, analyst and CI roles, a $5 budget alert, and OIDC plans in CI.

The existing loader and write-audit-publish code wrote April 2026 to the Glue table, by setting
`ICEBERG_CATALOG=glue`. The table reconciles with Gold: 117,333 pitches in 392 games, 0 games differ. Athena
queries it for the 10 MB minimum ($0.00005 per query), including time travel to earlier snapshots. 14
out-of-policy actions were denied. Idle cost is a fraction of a cent a month. [More](docs/aws.md)

## Tech stack

Python 3.12 (pandas, PyArrow, psycopg) · PostgreSQL 17 · dbt Core 1.12 · RustFS (S3-compatible) ·
Kafka 4.3 (KRaft) · Spark 4.2 Structured Streaming · Apache Iceberg 1.12 (REST catalog, PyIceberg, Spark 4.1,
DuckDB) · Apache Airflow 3.4 (LocalExecutor) · OpenLineage + Marquez 0.51 · Grafana 13 · Streamlit 1.68 · Docker Compose
(profiles) · pytest and ruff · GitHub Actions (lint, tests against PostgreSQL, Airflow DAG integrity, dbt build
and parse on a fixture, dashboard AppTest, image build)

## Quick start

Requires Docker with Compose v2. Local development credentials only: RustFS `localhost:9000` and console `:9001`
(rustfsadmin / rustfsadmin), PostgreSQL `localhost:5432` (statcast / statcast).

Host ports are set in `.env` (copy `.env.example`). If another PostgreSQL already holds 5432, set for example
`POSTGRES_PORT=5433`; containers still reach it on 5432 over the Compose network. Scripts run on the host read
`POSTGRES_PORT` from the environment, so export it there too.

```sh
docker compose up -d rustfs postgres create-buckets && docker compose --profile jobs build

# Backfill a range: Bronze -> Silver -> Gold -> marts (the full season takes about 25 minutes, mostly polite downloads)
docker compose run --rm extract   --start-date 2026-03-25 --end-date 2026-03-31
docker compose run --rm transform --start-date 2026-03-25 --end-date 2026-03-31
docker compose run --rm load      --start-date 2026-03-25 --end-date 2026-03-31
docker compose run --rm dbt build

# Daily runs (primary): Airflow on http://localhost:8080 (airflow / airflow); dashboards and lineage
docker compose --profile orchestration --profile observability up -d
docker compose exec airflow-scheduler airflow dags unpause statcast_daily
scripts/backfill.sh 2026-09-21 2026-09-27      # game dates, one at a time (always --max-active-runs 1)
# Grafana http://localhost:3000 (admin / admin) · Marquez http://localhost:3001 · alerts: curl localhost:8099

# Daily run without Airflow (fallback): extract -> transform -> wap -> load -> dbt build, then ALWAYS dq all
scripts/run_daily.sh

# Look at it: the dashboard on http://localhost:8501 (docs/dashboard.md)
docker compose --profile dashboard up -d
docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/sabermetrics_leaderboards.sql
docker compose exec -T postgres psql -U statcast -d statcast -c "SELECT * FROM dq.latest WHERE status <> 'pass'"

# Lakehouse: Silver -> Iceberg, write-audit-publish a day, reconcile with Gold (docs/iceberg.md)
docker compose --profile lakehouse up -d iceberg-rest
docker compose --profile lakehouse run --rm lakehouse pipeline.lakehouse.load_iceberg --season 2026
docker compose --profile lakehouse run --rm lakehouse pipeline.lakehouse.reconcile --season 2026

# Tests (the PostgreSQL integration tests run when TEST_DATABASE_URL is set, as in CI)
pip install -r requirements-dev.txt && ruff check . && pytest
```

## Project structure

```text
pipeline/           the Python package, run as `python -m pipeline.<step>.<module>`
  common/           config, S3 helpers, polite HTTP client, watermark dates, schedule parsing
  extract/          schedule + one Savant CSV per game date -> Bronze
  transform/        contract check, typing, dedupe, row rules -> Silver Parquet + quarantine
  load/             versioned migrations, players / games / pitch upserts -> Gold
  quality/          data contract (contracts/statcast_csv.yml), drift, completeness, volume, freshness, dq CLI
  stream/           live feed -> pitch events, Kafka replayer, Spark velocity monitor (+ its Dockerfile)
  lakehouse/        Iceberg table, write-audit-publish, maintenance, reconciliation, Spark demos (+ its Dockerfile)
  observability/    per-run metrics -> ops.pipeline_runs
airflow/dags/       statcast_daily, lakehouse_maintenance, statcast_common/ (operator, callbacks, lineage datasets)
observability/      Grafana provisioning (datasources, dashboard, freshness alert), Marquez config, alert sink
scripts/            run_daily.sh (fallback), postgres/ (Airflow/Marquez/Grafana databases), validation/, demos/
infra/terraform/    AWS: bootstrap (state bucket), envs/dev, modules/ storage, catalog, iam
dbt/                staging / intermediate / marts, stat macros, data tests, CI fixture
sql/                migrations 001-010 and analysis queries
tests/              pytest: rules, contract and drift, checks, runner, extraction with fakes, PostgreSQL upserts
docs/               the details, linked below
```

**Docs:**
- [Design decisions](docs/design-decisions.md)
- [Sabermetrics and formulas](docs/sabermetrics.md)
- [Validation against Savant](docs/savant-validation.md)
- [Data quality and thresholds](docs/data-quality.md)
- [Failure demos](docs/failure-demos.md)
- [Streaming: Kafka + Spark](docs/streaming.md)
- [Lakehouse: Apache Iceberg](docs/iceberg.md)
- [Orchestration: Airflow](docs/orchestration.md)
- [Observability: metrics, alerts, lineage](docs/observability.md)
- [Dashboard: Streamlit](docs/dashboard.md)
- [AWS: Terraform, S3, Glue, Athena](docs/aws.md)
- [Pipeline verification](docs/verification.md)
- [Known limitations](docs/known-limitations.md)

## Roadmap

| Phase | Adds |
|---|---|
| **1. Batch warehouse** ✅ | Bronze/Silver/Gold, idempotent loads, quarantine, star schema, CI |
| **2. dbt sabermetrics** ✅ | wOBA, xwOBA, FIP, K−BB%, barrels, whiff%, CSW%, validated against Savant, 73 dbt tests |
| **3. Data quality** ✅ | Data contract, schema drift, partition isolation, completeness/volume/freshness, dbt model contracts, check history |
| **4. Streaming** ✅ | Kafka replay of live pitch events, Spark Structured Streaming velocity windows and alerts, DLQ |
| **5. Lakehouse** ✅ | Iceberg table of Silver pitches on a REST catalog: three engines, time travel, schema and partition evolution, write-audit-publish branches, compaction and expiry |
| **6. Orchestration** ✅ | Airflow 3.4: one game date per data interval, sensor, retries with backoff, idempotent backfills, WAP into Iceberg as the Silver of record, quality gate, failure callbacks and alerts, weekly Iceberg maintenance |
| **7. Cloud** ✅ | Terraform on AWS: S3 with remote state and locking, Glue Data Catalog for the Iceberg table (same WAP code, `ICEBERG_CATALOG=glue`; one month reconciled with Gold, 0 games differ), Athena with time travel, least-privilege IAM roles (14 access-denied tests), $5 budget alert, OIDC `terraform plan` in CI |
| **8. Observability** ✅ | Per-run metrics in PostgreSQL, Grafana dashboard and freshness alert, OpenLineage lineage from Airflow and dbt in Marquez |
| **9. Dashboard** ✅ | Streamlit app on the marts: pitcher arsenal and velocity by game, hitter lines with Savant-validated marks, leaderboards, live velocity alerts, data health; read-only role, cached queries, AppTest in CI |

Data: [Baseball Savant](https://baseballsavant.mlb.com/csv-docs) and the [MLB Stats API](https://statsapi.mlb.com).
Data © MLB Advanced Media. A personal educational project, not affiliated with MLB.

## License

MIT. See [LICENSE](LICENSE).
