# MLB Statcast Data Platform

A batch data platform for every pitch of the 2025 and 2026 MLB regular seasons. It downloads Baseball Savant's
pitch-level export politely, one day at a time, into Bronze/Silver layers in S3-compatible storage, then loads a
PostgreSQL star schema with idempotent upserts. dbt computes sabermetrics (wOBA, xwOBA, FIP, whiff%, barrels),
validated player by player against Savant's own leaderboards. A versioned data contract, schema-drift detection,
completeness against the MLB schedule, volume and season-aware freshness checks guard every layer. A broken day
is isolated while the good days flow, and a final gate marks the run failed. Finished games can also be
replayed live through Kafka into Spark Structured Streaming, which raises velocity-drop alerts from season
baselines with exactly-once results across a crash. The Silver pitches also live in an Apache Iceberg table,
read by Spark, DuckDB and PyIceberg alike, with time travel, schema and partition evolution, and
write-audit-publish through branches.

## Architecture

```mermaid
flowchart LR
    SAV[Baseball Savant<br/>CSV per game date] --> EX[extract]
    MLB[MLB Stats API<br/>schedule · people] --> EX
    EX --> B[(Bronze<br/>raw CSV)]
    B --> TR[transform<br/>contract + drift · types<br/>dedupe · row rules]
    TR --> S[(Silver<br/>Parquet)]
    TR --> Q[(quarantine<br/>rows · isolated days)]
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

Bronze and Silver live in RustFS (S3 API), partitioned `game_date=YYYY-MM-DD/`. Gold, the marts and the
data-quality history live in PostgreSQL 17.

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
- **Bugs found by the checks:**
  - A cancelled game counted as played.
  - A float4 `sum()` made the marts depend on row order. Two seasons in Gold now produce byte-identical 2026 marts.

## Tech stack

Python 3.12 (pandas, PyArrow, psycopg) · PostgreSQL 17 · dbt Core 1.12 · RustFS (S3-compatible) ·
Kafka 4.3 (KRaft) · Spark 4.2 Structured Streaming · Apache Iceberg 1.12 (REST catalog, PyIceberg, Spark 4.1,
DuckDB) · Docker Compose · pytest (218 tests) and ruff ·
GitHub Actions (lint, tests against PostgreSQL, dbt build on a fixture, image build)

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

# Daily run: extract -> transform -> load -> dbt build, then ALWAYS dq all (the gate). Exit 1 = see dq.latest
scripts/run_daily.sh

# Look at it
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
  lakehouse/        Iceberg table, Silver loader, write-audit-publish, reconciliation, Spark demos (+ its Dockerfile)
scripts/            run_daily.sh, validation/ (Savant comparisons, threshold measurement), demos/ (failure and stream demos)
dbt/                staging / intermediate / marts, stat macros, data tests, CI fixture
sql/                migrations 001-009 and analysis queries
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
| 6. Cloud | Terraform-managed AWS: S3, RDS / Redshift, scheduled jobs |
| 7. Dashboard | Pitcher/hitter analytics app on Gold, plus a data-quality dashboard on `dq` |

Data: [Baseball Savant](https://baseballsavant.mlb.com/csv-docs) and the [MLB Stats API](https://statsapi.mlb.com).
Data © MLB Advanced Media. A personal educational project, not affiliated with MLB.
