# MLB Statcast Data Platform

A batch data warehouse that loads every pitch of the 2026 MLB regular season (over 700,000 pitches, each with
velocity, spin, movement, location and batted-ball data) from Baseball Savant into a PostgreSQL star schema,
through Bronze, Silver and Gold layers.

**Phase 1 of a multi-phase platform.** It is built to be rerun safely: every stage is idempotent, late data
corrections are picked up automatically, and bad rows are quarantined with a reason instead of silently dropped.

**Stack:** Python 3.12 · pandas / PyArrow · PostgreSQL 17 · RustFS (S3-compatible object storage) ·
Docker Compose · pytest · GitHub Actions

## What it does

| Layer | Where | What's in it |
|---|---|---|
| **Bronze** | `s3://bronze/statcast/game_date=YYYY-MM-DD/statcast.csv` | The raw Savant CSV for each game date, byte-for-byte as downloaded, plus the MLB schedule and pipeline state |
| **Silver** | `s3://silver/statcast/game_date=YYYY-MM-DD/statcast.parquet` | 52 curated, typed, deduplicated columns as Parquet, plus `qc_flags` for data-quality warnings; impossible rows go to `s3://silver/_quarantine/` with a `reason` |
| **Gold** | PostgreSQL schema `gold` | Star schema: `fact_pitch` (one row per pitch, with `qc_flags`) plus `dim_player` and `dim_game` |

## Architecture

```mermaid
flowchart LR
    subgraph sources[Public sources]
        SCHED[MLB Stats API<br/>schedule]
        SAV[Baseball Savant<br/>Statcast CSV export]
        PEOPLE[MLB Stats API<br/>people]
    end

    subgraph rustfs[RustFS object storage]
        BRONZE[(bronze<br/>raw CSV per game_date<br/>watermark state)]
        SILVER[(silver<br/>Parquet per game_date)]
        QUAR[(silver/_quarantine<br/>rejected rows + reason)]
    end

    subgraph pg[PostgreSQL 17 · schema gold]
        FACT[fact_pitch]
        DP[dim_player]
        DG[dim_game]
    end

    SCHED -->|game dates| EX[extract_statcast.py]
    SAV -->|one request per day| EX
    EX --> BRONZE
    BRONZE --> TR[build_silver.py<br/>types · dedupe · validate]
    TR --> SILVER
    TR --> QUAR
    SILVER --> LD[load_postgres.py<br/>migrations · upserts]
    PEOPLE -->|names, handedness| LD
    LD --> FACT
    LD --> DP
    LD --> DG
    DP --- FACT
    DG --- FACT
```

## Quick start

Requires Docker with Compose v2.

```sh
git clone https://github.com/Rohitcvs/mlb-statcast-platform.git
cd mlb-statcast-platform

# Start storage + database, create the buckets, build the job image
docker compose up -d rustfs postgres create-buckets
docker compose --profile jobs build

# Backfill the first week of the season: Bronze -> Silver -> Gold
docker compose run --rm extract   --start-date 2026-03-25 --end-date 2026-03-31
docker compose run --rm transform --start-date 2026-03-25 --end-date 2026-03-31
docker compose run --rm load      --start-date 2026-03-25 --end-date 2026-03-31

# Or the whole regular season (about 25 minutes, mostly polite one-day-at-a-time Savant downloads)
docker compose run --rm extract   --start-date 2026-03-25 --end-date 2026-09-27
docker compose run --rm transform --start-date 2026-03-25 --end-date 2026-09-27
docker compose run --rm load      --start-date 2026-03-25 --end-date 2026-09-27

# Daily incremental run: no dates. Extract uses the watermark; transform and load pick up what it wrote.
docker compose run --rm extract && docker compose run --rm transform && docker compose run --rm load

# Query it
docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/sanity_checks.sql
```

Services: RustFS API `localhost:9000`, RustFS console `http://localhost:9001` (rustfsadmin / rustfsadmin),
PostgreSQL `localhost:5432` (statcast / statcast). Every setting is an environment variable with a localhost default
(see [common/config.py](common/config.py) and [.env.example](.env.example)), so the jobs also run outside Docker.
These are local development credentials only.

Tests (no network or Docker needed; the PostgreSQL integration tests run when `TEST_DATABASE_URL` is set, as in CI):

```sh
pip install -r requirements-dev.txt
ruff check . && ruff format --check .
pytest
```

## Verification results

Run from empty volumes on 2026-12-02. The first two blocks used the original single-threshold quality rule
(release_speed 40–110 mph); the data-quality block shows the full-season reprocess with severity levels.

**First 7 game dates (March 25–31), then the same range again:**

| Date | Bronze pitches | Silver valid | Quarantined |
|---|---:|---:|---:|
| 2026-03-25 | 258 | 258 | 0 |
| 2026-03-26 | 3,310 | 3,310 | 0 |
| 2026-03-27 | 2,247 | 2,247 | 0 |
| 2026-03-28 | 4,775 | 4,775 | 0 |
| 2026-03-29 | 3,662 | 3,662 | 0 |
| 2026-03-30 | 4,346 | 4,341 | 5 (release_speed < 40 mph, see below) |
| 2026-03-31 | 4,012 | 4,012 | 0 |
| **Total** | **22,610** | **22,605** | **5** |

| | First run | Rerun |
|---|---:|---:|
| `fact_pitch` rows | 22,605 | 22,605 |
| `dim_player` rows | 771 | 771 |
| `dim_game` rows | 76 | 76 |
| Rows inserted / updated / deleted | 22,605 / 0 / 0 | **0 / 0 / 0** |
| Player API lookups | 771 | 0 (cache hit) |

**Full 2026 regular season (March 25 – September 27):**

| | |
|---|---:|
| Game dates (3 off days skipped, e.g. the All-Star break) | 184 |
| Bronze pitches | 716,792 |
| Silver valid / quarantined / duplicates | 716,450 / 342 / 0 |
| `fact_pitch` / `dim_player` / `dim_game` | 716,450 / 1,470 / 2,429 |
| Runtime: extract / transform / load / **total** | 1,197 s / 123 s / 222 s / **25.7 min** |

Extraction dominates because Savant is queried politely, one day at a time. `dim_game` holds 2,429 games, not 2,430,
because the schedule lists one game as Cancelled. All 342 quarantined rows broke the same rule: release speed
30.3–39.9 mph, mostly eephus pitches (EP) thrown by position players (catchers and infielders) in lopsided games.
Those are real pitches, which led to the severity levels described under [Data quality](#data-quality-severity-levels).

**Data quality: full-season reprocess with severity levels** (Silver rebuilt from Bronze with no re-download,
then Gold reloaded; transform 42 s, load 82 s):

| Severity | Rule | Before (single threshold) | After |
|---|---|---:|---:|
| ERROR | `release_speed_out_of_range` | 342 quarantined (40–110 mph) | **0** (25–110 mph) |
| ERROR | `spin_rate_out_of_range`, `balls/strikes_out_of_range`, `missing_*`, `unparseable_value`, `launch_speed_without_contact` | 0 | 0 |
| WARN | `slow_pitch` (< 50 mph) | – | 957 kept and flagged |
| WARN | `unusual_spin` (< 500 or > 3,500 rpm) | – | 581 kept and flagged |
| WARN | `unknown_description` | – | 0 |
| | **`fact_pitch` rows** | **716,450** | **716,792** (all of Bronze) |

The reload inserted the 342 previously quarantined pitches and updated the 1,178 existing rows whose `qc_flags`
changed. 1,520 pitches carry at least one flag, 18 of them both. All 342 sub-40 mph pitches are in `fact_pitch`
with `slow_pitch`, the 48 stale quarantine files were removed, and a further reload reported 0 / 0 / 0.

A later incremental run (no dates) re-read September 25–27 from the watermark and changed nothing: 12,836 rows,
0 inserted, 0 updated.

**Index effect**: all of Jacob Misiorowski's pitches from May 1 to June 30 (922 rows), with warm cache
([sql/analysis/explain_pitcher_date_range.sql](sql/analysis/explain_pitcher_date_range.sql)):

| | Plan | Buffers read | Execution time |
|---|---|---:|---:|
| Before | Parallel Seq Scan, 715,527 rows filtered out | 18,952 | 21.1 ms |
| After | Bitmap Index Scan on `idx_fact_pitch_pitcher_date` | 66 | **0.25 ms** |

**Sanity checks** ([sql/analysis/sanity_checks.sql](sql/analysis/sanity_checks.sql)):

<details>
<summary>Top 10 average four-seam velocity (min 200), top 10 average exit velocity (min 100 batted balls), pitches per team</summary>

| Pitcher | Four-seamers | Avg mph |
|---|---:|---:|
| Mason Miller | 555 | 101.4 |
| Edgardo Henriquez | 333 | 100.7 |
| Jacob Misiorowski | 1,677 | 100.6 |
| Jhoan Duran | 265 | 100.5 |
| Andrés Muñoz | 409 | 99.8 |
| Daniel Palencia | 317 | 99.2 |
| Chase Dollander | 280 | 98.9 |
| Seth Halvorsen | 313 | 98.9 |
| Louis Varland | 509 | 98.8 |
| Elvis Alvarado | 562 | 98.7 |

| Hitter | Batted balls | Avg exit velo |
|---|---:|---:|
| James Wood | 337 | 95.4 |
| Elly De La Cruz | 379 | 94.7 |
| Yordan Alvarez | 450 | 94.4 |
| Spencer Jones | 156 | 94.1 |
| Oneil Cruz | 227 | 94.1 |
| Aaron Judge | 153 | 94.0 |
| Pete Alonso | 437 | 93.9 |
| Munetaka Murakami | 257 | 93.9 |
| Shohei Ohtani | 372 | 93.3 |
| Jac Caglianone | 367 | 93.3 |

Pitches thrown per team range from 24,889 (ATH) to 22,658 (TB). Across all 30 teams, thrown and seen pitches each
sum to the 716,792 loaded. The leaderboards were identical before and after the severity change.
</details>

## Design decisions

### One Savant request per game date
Savant's CSV export **silently truncates at 25,000 rows**. I verified this: a 12-day request returned exactly
25,000 rows, keeping April 6–12 and dropping April 1–5 with no error. A busy day is about 4,800 pitches, so the
extractor asks for one day at a time (`game_date_gt` = `game_date_lt` = that day, regular season only). It also
treats any response at the cap as a failure. Each response is validated before it is stored: it must have the
pitch-level headers, every row must be for the requested date, and a day the schedule says had games can't be
empty. The client sends a descriptive User-Agent, waits at least 2.5 s between Savant requests, and retries
429/5xx with exponential backoff.

### Hive-style date partitions (`game_date=2026-03-28/`)
The partition value lives in the path, so:
- **Reprocessing is surgical.** Rerunning a day overwrites exactly one object per layer; nothing else is touched.
- **Readers can prune.** Spark, DuckDB, Athena and Trino understand `key=value` paths and skip partitions
  outside a date filter without opening them (useful in later phases).
- **It's self-describing.** You can see what a file holds from its path, which makes debugging and backfills simpler.

### Watermark + 3-day lookback
`s3://bronze/_state/statcast_watermark.json` stores the last game date a *fully successful* extract run covered.
A run with no dates re-reads from **two days before the watermark through yesterday**, because Statcast data is
corrected after games (pitch reclassifications, exit-velocity fixes, scoring changes). Two rules keep it safe:
- The watermark is written **only after every day in the run succeeds**. If day 5 of 7 fails, the next run retries all 7.
- It **never moves backwards**, so backfilling March doesn't make the next incremental run start over from March.

Days without games (the All-Star break, off days, rainout-only days) come from the MLB schedule and are skipped.
Postponed games appear in the schedule twice, so only games whose state is `Final` count.

### Silver: typed contract and dedupe
- **Types** are enforced per column (nullable `Int64`, `Float64`, `string`, `date32`). A value that doesn't parse
  (`"fast"` in `release_speed`) is quarantined, not silently turned into NULL.
- **Dedupe** on the natural key `(game_pk, at_bat_number, pitch_number)`, keeping the last occurrence.
- **Idempotent writes:** each day's Parquet file is fully overwritten on every run, and a quarantine file that
  no longer applies is deleted.
- Parquet is columnar and compressed: a 3.2 MB day of CSV becomes a 265 KB Parquet file.

### Data quality: severity levels
Not every outlier is an error. The first version quarantined anything under 40 mph and removed 342 real pitches:
position players lobbing eephus pitches in blowouts. That left holes in at-bats and undercounted team pitch
totals. Rules now have two severities, all configured in one place,
[transform/quality_rules.py](transform/quality_rules.py), with a comment explaining each threshold:

| Severity | What happens | Use it for |
|---|---|---|
| **ERROR** | Row goes to `s3://silver/_quarantine/` with a `reason`, never reaches Gold | Values that are **impossible** or unusable |
| **WARN** | Row is **kept**; the rule name is added to its `qc_flags` (Silver list, Gold `text[]`) | Values that are **rare but real** |

| Rule | Severity | Condition |
|---|---|---|
| `release_speed_out_of_range` | ERROR | outside 25–110 mph |
| `spin_rate_out_of_range` | ERROR | outside 0–4,000 rpm |
| `balls_out_of_range` / `strikes_out_of_range` | ERROR | pre-pitch count outside 0–3 / 0–2 |
| `missing_natural_key` | ERROR | `game_pk`, `at_bat_number` or `pitch_number` is NULL |
| `missing_required_field` | ERROR | `game_date`, `pitcher`, `batter` or a team is NULL (Gold needs them for partitions and foreign keys) |
| `unparseable_value` | ERROR | a value that doesn't fit the column's type |
| `launch_speed_without_contact` | ERROR | exit velocity on a pitch the bat never touched |
| `slow_pitch` | WARN | under 50 mph |
| `unusual_spin` | WARN | under 500 or over 3,500 rpm |
| `unknown_description` | WARN | a `description` value in neither contact vocabulary (Statcast added or renamed one) |

Every transform run logs a summary table of errors quarantined and warnings flagged, per rule (zero counts
included). Analysts can then decide per question: `WHERE cardinality(qc_flags) = 0` for strict velocity
research, everything for team pitch counts. A partial index (`WHERE cardinality(qc_flags) > 0`) makes "show me the
flagged pitches" fast without indexing the 99.8% of rows that are clean.

**What counts as bat contact.** Statcast measures exit velocity on most **fouls** (type `S`), not only balls
in play (type `X`): 112,883 of 129,101 fouls in 2026 have a `launch_speed`. So "contact" can't be `type = 'X'`.
It is an explicit, named set of `description` values. The [CSV docs](https://baseballsavant.mlb.com/csv-docs)
define `type` (B/S/X) but don't enumerate `description`, so the vocabulary is every value seen in the 2026
regular season (16 values), plus a few from earlier seasons, each unit-tested:

- **Contact:** `hit_into_play`, `foul`, `foul_tip`, `foul_bunt`, `bunt_foul_tip`, `foul_pitchout`,
  `hit_into_play_no_out`, `hit_into_play_score`
- **No contact:** `ball`, `blocked_ball`, `automatic_ball`, `hit_by_pitch`, `pitchout`, `called_strike`,
  `swinging_strike`, `swinging_strike_blocked`, `missed_bunt`, `automatic_strike`, `swinging_pitchout`, `intent_ball`

Contact is decided by `description`, not `type`: 9 catcher-interference pitches in 2026 are `type = S` with
`hit_into_play` and a measured exit velocity, and they are valid.

### Gold: star schema and upserts
`fact_pitch` holds the measurements (one row per pitch). `dim_player` and `dim_game` hold descriptive
attributes, so names and venues are stored once and queries read naturally (`JOIN dim_player ON player_id = pitcher`).
- **Upsert:** `INSERT … ON CONFLICT (game_pk, at_bat_number, pitch_number) DO UPDATE`. A reload of the same data
  can't create duplicates, and corrected values update rows in place.
- **`WHERE (…) IS DISTINCT FROM (…)`** on the update means unchanged rows aren't rewritten at all. Reruns report
  `inserted 0, updated 0`, and PostgreSQL doesn't accumulate dead row versions that VACUUM would have to clean up.
- **Bulk path:** each day is `COPY`'d into a temporary staging table, then upserted with one set-based statement,
  all in one transaction per day. A day loads completely or not at all.
- **Removals:** after the upsert, that date's fact rows that are no longer in Silver are deleted (a pitch Savant
  removed, or one that is now quarantined). Gold always mirrors Silver for every date it reloads.
- **Player cache:** names and handedness come from the MLB Stats API `people` endpoint, 100 ids per request. The
  `dim_player` table is the cache: only ids not already there are requested, so each player is fetched once.
  `bats` comes from the API (`S` = switch hitter), because the pitch-level `stand` column only says which side a
  hitter stood on for that pitch.

### Indexes
| Index | Serves |
|---|---|
| `PRIMARY KEY (game_pk, at_bat_number, pitch_number)` | Uniqueness, the upsert's conflict check, and lookups by game |
| `(pitcher, game_date)` | "All pitches by pitcher X between two dates": equality column first, range column second. Also covers pitcher-only filters, so no separate `pitcher` index is needed |
| `(batter, game_date)` | The same pattern for hitters |
| `(game_date)` | League-wide date ranges, and the loader's per-date delete step |
| `(game_date) WHERE cardinality(qc_flags) > 0` | Partial index over only the ~1,500 flagged pitches, for data-quality review |

Every index slows writes slightly and takes disk space, so each one maps to a query pattern above.

### Versioned migrations
Schema changes are numbered SQL files ([sql/001_create_gold.sql](sql/001_create_gold.sql),
[sql/002_index_fact_pitch.sql](sql/002_index_fact_pitch.sql), [sql/003_add_qc_flags.sql](sql/003_add_qc_flags.sql)),
applied in order by [load/migrate.py](load/migrate.py). Migration 003 shows the point: a populated database
gained `qc_flags` with `ALTER TABLE … ADD COLUMN … DEFAULT '{}'`. That is a metadata-only change, so the 716k
existing rows weren't rewritten, and the next load filled in the flags.
Each migration runs in its own transaction together with its row in `public.schema_migrations`, so it is either
fully applied and recorded or not applied at all. The table also stores each file's SHA-256: editing an
already-applied migration fails loudly instead of letting databases drift apart. A PostgreSQL advisory lock stops
two loaders migrating at once.

### Reproducibility
Python packages and Docker images are pinned to exact versions. Config comes from environment variables with
localhost defaults. CI runs ruff, applies every migration to an empty PostgreSQL service container (twice, to
prove the rerun is a no-op), runs the unit tests and the upsert/migration integration tests against it, then
validates the Compose file and builds the image.

## Project structure

```text
common/                 shared code: env config, S3 helpers, polite HTTP client, watermark date logic, schedule parsing
extract/                extract_statcast.py: schedule + one Savant CSV per game date -> Bronze
transform/              build_silver.py: typing, dedupe, quality rules -> Silver Parquet + quarantine
                        quality_rules.py: every data-quality rule, threshold and severity in one config
load/                   migrate.py (versioned SQL migrations), load_postgres.py (players, games, pitch upserts)
sql/                    001_create_gold.sql, 002_index_fact_pitch.sql, 003_add_qc_flags.sql: migrations, in order
sql/analysis/           sanity_checks.sql, explain_pitcher_date_range.sql
tests/                  pytest: every quality rule and description value, watermark logic, extraction with fakes,
                        upserts and qc_flags against PostgreSQL
.github/workflows/      CI: ruff + pytest (with a PostgreSQL service) + Compose validation + image build
docker-compose.yml      RustFS, PostgreSQL, bucket setup, and the extract / transform / load jobs
```

## Roadmap

| Phase | Adds |
|---|---|
| **1. Batch warehouse** (this repo) | Bronze/Silver/Gold, idempotent loads, quarantine, star schema, CI |
| 2. dbt sabermetrics | dbt models on Gold: wOBA, xwOBA, barrel rate, whiff/chase rates, Stuff-style pitch metrics, with dbt tests |
| 3. Streaming | Kafka for live pitch events and Spark Structured Streaming into the lake |
| 4. Lakehouse | Apache Iceberg tables (schema evolution, time travel) instead of plain Parquet partitions |
| 5. Cloud | Terraform-managed AWS: S3, RDS / Redshift, scheduled jobs |
| 6. Monitoring | Freshness and volume alerts, quarantine-rate tracking, data-quality dashboards |
| 7. Dashboard | Interactive pitcher/hitter analytics app on top of Gold |

## Data sources

- [Baseball Savant Statcast search](https://baseballsavant.mlb.com/statcast_search) and
  [CSV column documentation](https://baseballsavant.mlb.com/csv-docs)
- [MLB Stats API](https://statsapi.mlb.com/api/v1/schedule?sportId=1&season=2026&gameType=R): schedule and people endpoints

Data © MLB Advanced Media. This is a personal educational project, not affiliated with MLB.
