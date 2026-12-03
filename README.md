# MLB Statcast Data Platform

A batch data warehouse that loads every pitch of the 2026 MLB regular season (over 700,000 pitches, each with
velocity, spin, movement, location and batted-ball data) from Baseball Savant into a PostgreSQL star schema,
through Bronze, Silver and Gold layers, then computes sabermetrics (wOBA, xwOBA, FIP, whiff%, barrels...)
with dbt and validates them against Baseball Savant's published leaderboards. Data contracts, schema-drift
detection and completeness, volume and freshness monitoring guard every layer, with a queryable history of results.

- **Phase 1, batch warehouse:** idempotent Bronze → Silver → Gold loads; late Statcast corrections are picked up
  automatically; impossible rows are quarantined and unusual ones flagged.
- **Phase 2, [sabermetrics with dbt](#sabermetrics-phase-2-dbt):** staging → intermediate → marts with 73 data
  tests. Player plate appearances match Savant exactly, and pitcher K%, BB%, HR and batters faced match exactly.
- **Phase 3, [data quality hardening](#data-quality-phase-3):** a versioned data contract for the Savant CSV,
  schema-drift detection that stops a broken day before Silver, completeness against the MLB schedule (every game
  and its final score), volume thresholds measured on 2026, season-aware freshness, dbt model contracts, and
  every check result stored in `dq.check_results`.

**Stack:** Python 3.12 · pandas / PyArrow · PostgreSQL 17 · dbt Core · RustFS (S3-compatible object storage) ·
Docker Compose · pytest · GitHub Actions

## What it does

| Layer | Where | What's in it |
|---|---|---|
| **Bronze** | `s3://bronze/statcast/game_date=YYYY-MM-DD/statcast.csv` | The raw Savant CSV for each game date, byte-for-byte as downloaded, plus the MLB schedule and pipeline state |
| **Silver** | `s3://silver/statcast/game_date=YYYY-MM-DD/statcast.parquet` | 54 curated, typed, deduplicated columns as Parquet, plus `qc_flags` for data-quality warnings; impossible rows go to `s3://silver/_quarantine/` with a `reason` |
| **Gold** | PostgreSQL schema `gold` | Star schema: `fact_pitch` (one row per pitch, with `qc_flags`) plus `dim_player` and `dim_game` |
| **dbt** | PostgreSQL schemas `staging`, `intermediate`, `marts` | Season stats per hitter, pitcher, pitch type, team and league |
| **Data quality** | PostgreSQL schema `dq` | `check_results` (every check, every run), `latest` (current state), `schema_snapshots` (Bronze schema per day) |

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
    BRONZE --> TR[build_silver.py<br/>contract + drift · types · dedupe · row rules]
    TR --> SILVER
    TR --> QUAR
    SILVER --> LD[load_postgres.py<br/>migrations · upserts]
    PEOPLE -->|names, handedness| LD
    LD --> FACT
    LD --> DP
    LD --> DG
    DP --- FACT
    DG --- FACT

    subgraph dbt[dbt · Phase 2]
        STG[staging<br/>views]
        INT[intermediate<br/>pitches · PAs · batted balls]
        MART[marts<br/>hitter · pitcher · arsenal · team · league]
    end
    FACT --> STG
    DP --> STG
    DG --> STG
    STG --> INT --> MART

    subgraph dqs[PostgreSQL · schema dq · Phase 3]
        DQ[(check_results · latest<br/>schema_snapshots)]
    end
    CONTRACT[contracts/statcast_csv.yml] -.-> TR
    TR -->|contract, drift, row rules| DQ
    FACT --> CHK[run_checks.py<br/>completeness · volume · freshness]
    SCHED -.->|source of truth| CHK
    CHK --> DQ
    MART -->|dbt tests, model contracts| DQ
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

# Daily incremental run: extract -> transform -> load -> dbt build, then ALWAYS dq all (the final gate).
# No dates: extract uses the watermark; transform and load pick up what it wrote. Exit code 1 = look at dq.latest.
scripts/run_daily.sh

# Query it
docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/sanity_checks.sql

# Phase 2: build and test the sabermetrics marts (about 15 s), then browse the docs and lineage graph
docker compose --profile jobs build dbt
docker compose run --rm dbt build
docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/sabermetrics_leaderboards.sql
docker compose run --rm dbt docs generate
docker compose run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8080   # http://localhost:8080

# Phase 3: data-quality checks (transform already ran the contract), then what is failing right now
docker compose run --rm dq all
docker compose run --rm dq dbt-results
docker compose exec -T postgres psql -U statcast -d statcast -c "SELECT * FROM dq.latest WHERE status <> 'pass'"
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

## Sabermetrics (Phase 2: dbt)

[dbt](https://docs.getdbt.com/) turns the Gold tables into season statistics with plain SQL `SELECT`s. dbt handles
build order, materialization, testing and documentation. The project lives in [dbt/](dbt/) and runs as the `dbt`
Compose job.

### Why the models are layered

| Layer | Schema | Materialized | Job |
|---|---|---|---|
| **staging** | `staging` | views | One model per source table, one row per source row: renames (`pitcher` → `pitcher_id`), the season filter, surrogate keys. No logic. |
| **intermediate** | `intermediate` | tables | Reusable building blocks: `int_pitches` (teams, swing flags, outs and runs per pitch), `int_plate_appearances`, `int_batted_balls`, `int_woba_weights` |
| **marts** | `marts` | tables | One table per question: `mart_hitter_season`, `mart_pitcher_season`, `mart_pitch_arsenal`, `mart_team_season`, `mart_league_season` |

Each layer has one job:
- **Staging** isolates the source. If Gold renames a column, only one staging model changes.
- **Intermediate** holds logic that several marts share, written once. Innings pitched and plate appearances are
  defined in one place each, so hitter, pitcher and team stats can't drift apart.
- **Marts** are what analysts query.

Stat formulas live in [dbt/macros/sabermetrics.sql](dbt/macros/sabermetrics.sql). That is why team batting, player
batting and the league line are guaranteed to use identical definitions. `dbt docs generate` produces a browsable
site with every model, every column description (the formulas below), and the **lineage graph**: open the docs (see
Quick start) and click the graph icon at the bottom right to see `source → staging → intermediate → marts`.

### The stats, in plain words

Rates are stored as fractions (`0.254` = 25.4%). *Qualified* follows MLB's batting/ERA title rules: hitters 502+
PA (3.1 per team game), pitchers 162+ IP (1 per team game). The marts keep everyone and flag `is_qualified`.

**Hitting** ([mart_hitter_season](dbt/models/marts/mart_hitter_season.sql))

| Stat | Formula | What it tells you |
|---|---|---|
| AVG | H / AB | How often an at bat ends in a hit. |
| OBP | (H + BB + HBP) / (AB + BB + HBP + SF) | How often a hitter reaches base: avoiding outs is the core of offense. |
| SLG | TB / AB | Bases per at bat; rewards extra-base hits. |
| OPS | OBP + SLG | Popular quick summary; crude because it adds two different scales. |
| ISO | SLG − AVG = (TB − H) / AB | Raw power: extra bases per at bat. |
| BABIP | (H − HR) / (AB − K − HR + SF) | Average on balls in play. League ≈ .290; extreme values usually regress (luck, defense, speed). |
| K%, BB% | SO / PA, BB / PA | Strikeout and walk rates, per plate appearance. |
| **wOBA** | Σ woba_value / Σ woba_denom | Weighted on-base average. Every way of reaching base is weighted by the runs it is worth (a home run 2.0, a single 0.9, a walk 0.7 in 2026) on an OBP-like scale. It is the best single rate stat for offense. Savant stores each PA's weight in `woba_value`, so **no linear weights are hardcoded**: the season's weights come from the data ([int_woba_weights](dbt/models/intermediate/int_woba_weights.sql)). |
| **xwOBA** | Σ xwOBA value / Σ woba_denom | *Expected* wOBA. Each batted ball is credited with what balls with its exit velocity and launch angle are usually worth (`estimated_woba_using_speedangle`), not its actual result. Walks, HBP and strikeouts keep their real value. Measures contact quality without defense, ballpark or luck. |
| wOBA − xwOBA | | Positive = results beat contact quality ("lucky", or a skill xwOBA misses such as elite speed); negative = unlucky. |
| Avg exit velocity | mean launch_speed on batted balls | How hard the ball comes off the bat. |
| Hard-hit% | BBE ≥ 95 mph / BBE | Share of batted balls hit 95+ mph. |
| Barrel% | barrels / BBE | A barrel is the ideal speed + angle combination (historically ≥ .500 AVG and 1.500 SLG). Uses Savant's own `launch_speed_angle = 6`, present on every tracked ball, rather than re-deriving MLB's formula. |

BBE (batted-ball event) = a ball put in play with tracked exit velocity. Fouls have exit velocity too, but aren't
batted-ball events, matching Savant.

**Pitching** ([mart_pitcher_season](dbt/models/marts/mart_pitcher_season.sql))

| Stat | Formula | What it tells you |
|---|---|---|
| Batters faced | PAs against | The denominator for pitcher rates. |
| IP | outs recorded / 3 | Innings pitched. Shown both as a number (6.67) and in baseball notation (6.2 = six innings, two outs). |
| K%, BB%, K−BB% | SO / BF, BB / BF | K−BB% (dominance minus wildness) is one of the most predictive simple pitching stats. |
| **FIP** | (13·HR + 3·(BB + HBP) − 2·K) / IP + C | Fielding Independent Pitching: grades a pitcher only on what he controls without his fielders. Home runs hurt most, walks hurt, strikeouts help. |
| xwOBA / hard-hit% / barrel% allowed | as for hitters | Quality of contact the pitcher gives up. |

*How IP is computed.* `outs_when_up` is recorded before every pitch, so the outs made on a pitch = the next pitch's
outs − this pitch's outs (within the half-inning). That counts double and triple plays as 2 and 3, and catches
baserunning outs such as caught stealing or pickoffs. The last pitch of a half-inning completes it (3 − outs),
except in the game's final half-inning (walk-offs, rain-shortened games), where the outs come from the play itself.

*RA9-scaled FIP.* FIP's constant C puts it on a familiar runs scale:
C = league run rate − (13·lgHR + 3·(lgBB + lgHBP) − 2·lgK) / lgIP. FanGraphs uses league **ERA** (earned runs
only), but Statcast has no earned-run flag. So this project uses league **RA9** (all runs per 9 innings, from
`bat_score` → `post_bat_score` changes): 2026 RA9 = 4.548, so C = 3.470. Every FIP here is therefore about 0.3–0.4
higher than the FanGraphs number for the same pitcher; rankings are unaffected.

**Pitch arsenal** ([mart_pitch_arsenal](dbt/models/marts/mart_pitch_arsenal.sql)), per pitcher and pitch type

| Stat | Formula | What it tells you |
|---|---|---|
| Usage% | pitches of this type / all pitches thrown | Pitch mix. |
| Velocity, spin, movement | averages; movement = pfx × 12 (inches) | Induced vertical break: how much a pitch "rises" (fastballs) or drops (curveballs) vs. a spinless pitch. Horizontal break: arm-side run vs. glove-side sweep. |
| Whiff% | whiffs / swings | How often batters miss when they swing. A swing is a swinging strike, foul, foul tip, ball in play or bunt attempt; a whiff is a swinging strike, **foul tip**, missed bunt or bunt foul tip. Chosen by validation (below). |
| CSW% | (called strikes + whiffs) / pitches | How often a pitch wins outright. About .28–.30 is average. |
| xwOBA on contact | mean xwOBA on balls in play | How hard it gets hit when it's hit. |

**Teams** ([mart_team_season](dbt/models/marts/mart_team_season.sql)) use the same macros: batting as the batting
team, pitching (`p_` columns) as the fielding team, plus runs scored/allowed, RA9 and run differential.

### Data tests

| Kind | Severity | What |
|---|---|---|
| Generic `unique` / `not_null` | error | Every model's key (14 unique, 33 not-null tests) |
| Generic `relationships` | error | Player and game ids resolve to `gold.dim_player` / `gold.dim_game` (9) |
| Generic `accepted_values` | error / **warn** | Codes such as B/S/X, Top/Bot, L/R/S; a new Statcast `event` value is a warning |
| Generic `between` (custom macro) | error | `outs_recorded` in 0–3, `runs_scored` in 0–4 per pitch |
| [assert_hitter_pa_reconciles](dbt/tests/assert_hitter_pa_reconciles.sql) | error | Every hitter's PA = their rows in `int_plate_appearances`, and totals match |
| [assert_pitch_counts_reconcile](dbt/tests/assert_pitch_counts_reconcile.sql) | error | Pitch totals in pitcher, team, arsenal and league marts = `gold.fact_pitch` |
| [assert_rate_stats_in_range](dbt/tests/assert_rate_stats_in_range.sql) | error | Rate stats in [0, 1]. wOBA, SLG and ISO only from 50 PA, since one home run in one PA is a legitimate wOBA of 2.0 |
| League wOBA in .290–.340, BABIP in .270–.320, innings per game in 17–18.5 | **warn** | The league baseline looks like baseball |
| Qualified hitter with \|wOBA − xwOBA\| > .080 | **warn** | Unusual but possible: worth a look, not a failure |

Full season: **85 nodes (12 models + 73 tests): 85 pass, 0 warnings, 0 errors, 11 s** (37 s cold).

### Validation against Baseball Savant

[validation/compare_savant.py](validation/compare_savant.py) downloads Savant's 2026 expected-statistics and custom
pitcher leaderboards and compares every player they list (246 hitters, 46 pitchers):

| Hitter | PA (ours / Savant) | wOBA ours | wOBA Savant | xwOBA ours | xwOBA Savant |
|---|---|---:|---:|---:|---:|
| Shohei Ohtani | 618 / 618 | .376 | .377 | .397 | .397 |
| Juan Soto | 482 / 482 | .384 | .385 | .415 | .411 |
| Bobby Witt Jr. | 632 / 632 | .346 | .345 | .377 | .378 |
| Cal Raleigh | 530 / 530 | .295 | .297 | .311 | .312 |
| Vladimir Guerrero Jr. | 609 / 609 | .306 | .305 | .331 | .331 |

| Pitcher | IP (ours / Savant) | K% ours / Savant | BB% ours / Savant | HR ours / Savant |
|---|---|---|---|---|
| Paul Skenes | 174.1 / 174.1 | 28.1 / 28.1 | 6.9 / 6.9 | 20 / 20 |
| Zack Wheeler | 162.0 / 162.0 | 29.9 / 29.9 | 7.3 / 7.3 | 21 / 21 |
| Jacob deGrom | 162.2 / 162.2 | 30.1 / 30.1 | 6.9 / 6.9 | 20 / 20 |
| Yoshinobu Yamamoto | 185.0 / 185.0 | 25.7 / 25.7 | 5.9 / 5.9 | 20 / 20 |
| Chris Sale | 162.2 / 162.2 | 30.9 / 30.9 | 4.8 / 4.8 | 10 / 10 |

Across everyone Savant lists:
- **Exact matches:** hitter PA for all 246; pitcher K%, BB%, HR and batters faced for all 46.
- **Innings pitched:** exact for 45 of 46 pitchers.
- **wOBA:** mean absolute difference .0010.
- **xwOBA:** mean absolute difference .0009.

Gaps worth explaining:
- **wOBA convention (fixed).** The first build was .007 high on average. Savant's per-pitch `woba_value` credits
  reaching on an error or a fielder's choice as 0.9, like a single (the original *The Book* convention). Savant's
  leaderboards and FanGraphs score those plays as outs. The marts follow the leaderboards; that one rule took the
  mean gap from +.0067 to −.0004.
- **xwOBA > .005 for three hitters** (Spencer Steer −.008, Sal Stewart −.006, Richie Palacios −.005). They have
  the most PAs whose estimate is missing from the CSV export (16, 12 and 6). The marts fall back to the actual result
  for those PAs; Savant has its own internal estimates. Sal Frelick's +.007 wOBA has no such cause in the data.
- **Shane Baz, 180.0 vs 179.2 IP (one out).** An out was made between his last pitch and a reliever's first pitch.
  Pitch-level data can't tell whether it was a runner thrown out on the play (Baz's out) or a pickoff by the
  reliever, so the pitcher of the previous pitch gets it.
- **Savant's xwOBA** additionally adjusts some weakly hit balls for the batter's sprint speed. The CSV's
  `estimated_woba_using_speedangle` doesn't, which allows small (< .005) differences for very fast or slow runners.

#### Whiff%: definition chosen by validation

Two questions decide whiff%: do bunt attempts count as swings, and is a foul tip (a ball barely tipped straight into
the catcher's mitt, which is a strike) a whiff? Instead of picking by reading,
[validation/compare_whiff_definitions.py](validation/compare_whiff_definitions.py) computes whiff% four ways for
every pitcher + pitch type with 300+ thrown pitches and compares each to the `whiff_percent` column of Savant's 2026
pitch-arsenal leaderboard (published to one decimal place). Pitch counts match Savant for 791 of the 795.

| Definition | Exact match | Mean diff | Mean \|diff\| | Max \|diff\| |
|---|---:|---:|---:|---:|
| **Bunts are swings, foul tips are whiffs (chosen)** | **790 / 795** | **−0.00 pp** | **0.00 pp** | 1.6 pp |
| Bunts excluded, foul tips are whiffs | 307 / 795 | +0.05 pp | 0.13 pp | 1.3 pp |
| Bunts are swings, foul tips are not whiffs (first build) | 19 / 795 | −2.30 pp | 2.30 pp | 6.7 pp |
| Bunts excluded, foul tips are not whiffs | 9 / 795 | −2.25 pp | 2.26 pp | 6.5 pp |

The ten pitches with the most bunt attempts against them, where the bunt rule matters most (both columns count
foul tips as whiffs):

| Pitcher | Pitch | Pitches | Bunt attempts | Whiff% with bunts | Whiff% without bunts | Savant |
|---|---|---:|---:|---:|---:|---:|
| Cristopher Sánchez | SI | 1402 | 12 | **11.9** | 11.1 | 11.9 |
| Tim Hill | SI | 677 | 10 | **10.0** | 9.7 | 10.0 |
| Erik Miller | SI | 479 | 8 | **18.9** | 18.7 | 18.9 |
| Jacob Misiorowski | FF | 1677 | 7 | **40.2** | 40.5 | 40.2 |
| Trevor Rogers | FF | 1262 | 7 | **24.7** | 25.0 | 24.7 |
| Sandy Alcantara | SI | 865 | 7 | **12.0** | 12.2 | 12.0 |
| Aaron Ashby | SI | 826 | 7 | **16.7** | 16.7 | 16.7 |
| José A. Ferrer | SI | 751 | 7 | **13.3** | 13.0 | 13.3 |
| Jack Dreyer | FF | 494 | 7 | **25.3** | 26.0 | 25.3 |
| Eduardo Rodriguez | FF | 1225 | 6 | **21.6** | 21.8 | 21.6 |

The bunt question was the one asked, but the data showed the bigger error was elsewhere. Keeping bunt attempts was
already right (10 of 10 above). Leaving out foul tips made the first build about 2.3 points low on almost every
pitch. With both rules applied, the remaining 5 mismatches are the pitches whose pitch counts differ from Savant's.
CSW% (called strikes + whiffs) uses the same whiff flag.

### Leaderboards and findings

Run [sql/analysis/sabermetrics_leaderboards.sql](sql/analysis/sabermetrics_leaderboards.sql) for the full set.

| Top qualified hitters by wOBA | wOBA | xwOBA | | Top qualified pitchers by FIP | FIP | K% | IP |
|---|---:|---:|---|---|---:|---:|---:|
| Yordan Alvarez | .428 | .440 | | Jacob Misiorowski | 2.54 | 37.9 | 174.2 |
| Pete Crow-Armstrong | .398 | .373 | | Chris Sale | 2.66 | 30.9 | 162.2 |
| Willson Contreras | .388 | .374 | | Cam Schlittler | 2.93 | 31.4 | 193.2 |
| Ben Rice | .382 | .378 | | Dylan Cease | 2.93 | 34.9 | 169.0 |
| James Wood | .381 | .404 | | Jesús Luzardo | 3.15 | 30.3 | 179.2 |

1. **Luck, both ways.** Nolan Arenado's results beat his contact quality by the most of any qualified hitter
   (wOBA .348 vs xwOBA .300, **+.048**), followed by Ceddanne Rafaela (+.045) and Chandler Simpson (+.043), a
   speedster whose infield hits xwOBA undervalues. At the other end, JJ Wetherholt (−.034), Salvador Perez (−.033) and
   **Bobby Witt Jr. (−.031)** hit the ball better than their results show: candidates to improve next year.
2. **The nastiest pitches.** By whiff% (min 300 thrown): Mason Miller's slider (**56.3%**, with a 48.9% CSW, the
   best of the group), Adrian Morejon's changeup (56.0%) and Erik Miller's slider (53.4%). Six of the top 10 are
   sliders.
3. **Misiorowski was the most dominant starter.** Best qualified FIP (2.54), a 37.9% strikeout rate, a .225 xwOBA
   allowed, and a 100.6 mph average four-seamer, the fastest of any starter on Phase 1's velocity leaderboard.

## Data quality (Phase 3)

Phases 1 and 2 judge single rows (quarantine, `qc_flags`) and test the marts. Phase 3 checks the data **as a
whole**: is each file shaped the way the pipeline expects, is every game there, is the amount plausible, is it
recent enough? It also keeps a **history** of every check result in PostgreSQL. Every threshold was measured on
real data, not guessed, and then tested **out of sample**: the volume ranges come from the 2025 season and were
checked against 2026; the contract was written from 2026 and checked against 2025.

### Layers of protection

Each layer catches what the others can't see. A contract can't know that a game is missing, and a completeness
check can't know that a pitch speed is impossible.

| # | Layer | Runs in | Catches | On failure |
|---|---|---|---|---|
| 1 | **Data contract** ([contracts/statcast_csv.yml](contracts/statcast_csv.yml)) | transform, before Silver | The file's shape: columns, types, nullability, allowed values | ERROR stops that day |
| 2 | **Schema drift** ([quality/contract.py](quality/contract.py)) | transform, before Silver | Columns missing, renamed, retyped or new compared with the contract | ERROR stops the day, WARN keeps loading |
| 3 | **Row rules with severity** (Phase 1, [transform/quality_rules.py](transform/quality_rules.py)) | transform | An impossible or unusual value in one row | Quarantine the row, or flag it |
| 4 | **Completeness, volume, freshness** ([quality/gold_checks.py](quality/gold_checks.py), [quality/freshness.py](quality/freshness.py)) | `dq` job after load | Missing or extra games, partial days, stale data | ERROR / WARN |
| 5 | **dbt tests and model contracts** | `dbt build` | Wrong stats; a mart whose columns or types changed | The build fails (or warns) |
| 6 | **Validation against Savant** ([validation/](validation/)) | on demand | Wrong definitions (wOBA convention, whiff%) | Investigate and fix |

All results from layers 1–5 land in `dq.check_results`.

### 1. The data contract: the shape of the Savant CSV

A **data contract** is a written, versioned promise about the shape of data passed from a producer (Savant) to a
consumer (this pipeline). The pipeline checks every Bronze file against it **before** Silver is built, so a
broken export is stopped at the door instead of half-loading.

| | Data contract | Row-level quality rules |
|---|---|---|
| Judges | The **file**: which columns exist, their types, which values a column can hold by definition | Each **row**: is this value plausible? |
| Example | `balls` exists, is an integer, never empty, always 0–3 | This pitch's 140 mph is impossible |
| Action | Stop the whole day (ERROR), or warn | Quarantine or flag that one row |

The contract lists the 54 columns the pipeline reads, each with a type (`int`, `float`, `str`, `date`), whether it
may be empty, and where relevant `allowed` values or a `min`/`max` (`type` ∈ {B, S, X}, `balls` 0–3, `strikes` 0–2,
`p_throws`/`stand` ∈ {L, R}, `zone` 1–9 or 11–14, `woba_denom` ∈ {0, 1}, ...). Columns have three classes:

- **Required (32):** without these the pipeline can't produce correct Gold or marts: keys, game state, outcomes,
  wOBA inputs, and the scores used by the completeness check.
- **Optional (22):** enrichment such as spin axis, extension and release point. If one goes missing or changes
  type, the day still loads with that column as NULL and a WARN. Counts and rate stats stay right; only averages
  like velocity become NULL.
- **Unused (65):** in the export but not read by the pipeline. They are listed so a genuinely **new** column can
  be told apart from a known one.

Silver's column list and types are read from the same file, so the check and the typing can never disagree. Two
policy values were set from the 2026 data, where every file conformed 100%:
- A column's type is what **99%** of its values parse as. One stray value is a row problem that the row rules
  quarantine; a column that stops being numeric is drift.
- Value promises may be broken by up to **1%** of a file's rows (warn) before a required column fails the file.
  For comparison, if `balls` started being reported after the pitch instead of before, about 3% of rows would show
  a 4.

**Versioning.** The contract has a `version` (1.0.0) and a changelog in its header. A real team changes it like
an API, using semantic versioning:
- **PATCH:** documentation only.
- **MINOR:** backwards compatible, such as a new optional column or a wider domain.
- **MAJOR:** breaking, such as removing or renaming a required column, or narrowing a type.

The change goes in a pull request together with the code that needs it, and CI runs the contract tests. For a
major change, the consumers are updated first (Silver typing, a Gold migration, dbt models), then the contract,
then the affected dates are reprocessed. Here the producer can't be consulted, so changes follow drift reports
in `dq.check_results`, not guesses.

### 2. Schema drift

**Schema drift** means the export's columns or types change over time without notice. Each file's header and
inferred types are compared with the contract and classified:

| Drift class | Severity | What happens |
|---|---|---|
| `missing_required`: a required column missing (or renamed: a close new name is suggested) | **ERROR** | The day **stops**: no Silver, nothing loaded |
| `type_change` on a required column | **ERROR** | The day stops |
| `type_change` on an optional column | WARN | Loads with that column as NULL |
| `new_column`: a column the contract doesn't know | WARN | Logged, keeps loading |
| `missing_optional` | WARN | Loads with that column as NULL |
| `missing_unused`: a known but unused column disappeared | WARN | Harmless to us, but the export changed |
| `contract.nullability` / `contract.domains` | ERROR above 1% of rows, else WARN | Above 1% the column's meaning changed; below it the row rules handle the bad rows |

When a day **stops**, it is isolated (see the next section): no Silver for it, Gold keeps its last good version,
the reason goes to `s3://silver/_quarantine/game_date=…/contract_violation.json`, and the other days carry on.

#### Partition-level isolation: good partitions flow, bad ones are isolated, the run still fails

A broken file for one day shouldn't hold back the 14 good days in the same backfill, or the other days in the
3-day lookback. A broken day must not pass silently either. Each job has one job:

| Step | On a broken day | Exit code |
|---|---|---|
| `transform` | Skips the day: writes no Silver, records the contract checks as FAIL in `dq.check_results`, writes the reason to `_quarantine/…/contract_violation.json`, lists the day under `blocked` in its run manifest, and keeps processing the rest | **0** if the run itself completed (a crash or an unreachable bucket is still non-zero) |
| `load` | Loads every day in the manifest's `dates`, which are the days with valid Silver | 0 |
| `dbt build` | Builds the marts from what is in Gold | 0 unless a model or test fails |
| `dq all` | Runs last, **always** (see the runner below). `pipeline.isolated_partition` turns each blocked day into an ERROR; completeness also reports its games as missing | **1** if any ERROR was recorded in this run |

A real crash still stops the work steps. A data problem is not a crash: it is recorded where it happens and
reported once, at the end, by the gate. So the good partitions reach Gold and the marts the same morning, the
bad one is isolated with its reason, and the run is still marked **failed**. The scheduler goes red and the alert
fires. This is the same idea as a dead-letter queue: process what you can, park what you can't, and make the
parked items impossible to miss. When the day is fixed (a contract change, or Savant re-publishes the file), the
next transform of that date writes Silver, deletes the quarantine record, and the next `dq all` passes.

Why not let transform exit 1? Then `load` never runs, and the good days wait on the bad one. Why not exit 0
everywhere? Then a skipped day is a log line nobody reads. Splitting the work from the verdict avoids both.

#### The daily runner: the gate always runs

[scripts/run_daily.sh](scripts/run_daily.sh) runs the chain. A plain `a && b && dq all` has a hole: if extract
crashes, `&&` skips everything after it, **including the gate**, so nothing records that today's data is
missing. The runner closes it:

| Step | Runs when | Like Airflow's |
|---|---|---|
| `extract`, `transform`, `load`, `dbt build` | In order, only while every earlier step succeeded. After the first failure the rest are **skipped**, because their input would be missing or stale | `trigger_rule="all_success"` (the default) |
| `dq all` | **Always**, whatever happened above | `trigger_rule="all_done"` on the final check task |

The exit code is **1 if any step failed or `dq all` recorded an ERROR**, else 0. A summary lists each step as
`ok`, `FAILED (exit n)` or `skipped (upstream x failed)`. So when extract fails, freshness still records that
the watermark is behind, and the run is red for the right reason. Arguments go to extract
(`scripts/run_daily.sh --start-date 2026-06-01 --end-date 2026-06-03`).

The behaviour is tested with a fake `docker` on the PATH ([tests/test_run_daily.py](tests/test_run_daily.py)):
- every step succeeds: exit 0
- a failed step skips the rest, but not the gate
- a failed extract still runs the gate
- an ERROR from the gate alone fails the run

**Schema history.** The detected schema (names plus inferred types, hashed) is recorded per day in
`dq.schema_snapshots`, so drift over time is one query:

```sql
SELECT schema_hash, count(*) AS days, min(game_date), max(game_date)
FROM dq.schema_snapshots GROUP BY 1 ORDER BY 3;
```

On 2026 this shows **two** schemas: 182 days alike, and 2026-03-25/26 different. That is real baseball, not a data
problem. On opening days nobody had a previous game, so `pitcher/batter_days_since_prev_game` are empty for the
whole file. These are unused columns, so the contract correctly ignores them; the snapshot still makes it
visible.

Cost: inferring types on all 119 columns adds about 0.7 s per game date. That's about 2 minutes on a full-season
reprocess and about 2 s on a daily run.

### 3. Completeness and volume

The **MLB Stats API schedule** is the source of truth for which games should exist. Statcast can't tell you
about a game it doesn't have.

| Check | Severity | Question |
|---|---|---|
| `completeness.missing_games` | ERROR | Does every played regular-season game (Final or Completed Early) have pitches in Gold? |
| `completeness.unscheduled_games` | ERROR | Does Gold have pitches for a game the schedule doesn't list as played? |
| `completeness.final_score` | ERROR | Does the final score rebuilt from Gold's pitches match the official final score? |
| `volume.game_pitches` | WARN | Are pitches **per inning played** within the measured range? |
| `volume.day_pitches` | WARN | Is the day's total close to (games that day × typical pitches per game)? |

Results are one row per check per game date, with the game ids behind a warning or failure in `details`.

**A real bug found while measuring.** The schedule API reports `abstractGameState = "Final"` for postponed and
*cancelled* games too, so game 823490 (2026-09-27, cancelled for rain) counted as played and would have been a
false "missing game" every day. `played_games()` now also excludes `Postponed` and `Cancelled` detailed states,
with a test.

**Final-score reconciliation.** `post_bat_score` is the batting team's score after each play, so the highest
score each team reaches in Gold is its final score. It matched the official score for **2,429 of 2,429** games in 2026 and **2,430 of 2,430** in 2025.
A game missing its last innings ends with the wrong score, which pitch counts alone might miss. The failure demo
shows the limit: randomly removed pitches don't change the final score (the scoring pitches usually survive), so
holes *inside* a game are caught by volume, not by this check.

**Rain-shortened and extra-inning games are real.** A 6-inning rain game (208 pitches) and a 13-inning game
(456) look like outliers by raw count. Dividing by **innings played** (half-innings / 2; a home team that doesn't
bat in the 9th has 17 half-innings) puts every game on one scale: 2026 ranges from 23.65 to 47.76 pitches per
inning, including the rain-shortened 6-inning game (37.8). The day check divides by √games, because the spread of a
sum of *n* games grows with √n. That makes a 1-game day and a 16-game day comparable.

Both ranges use **Tukey's outer fences** (Q1 − 3·IQR, Q3 + 3·IQR). They mark "far out" values without assuming a
bell curve.

### 4. Freshness, season-aware

Freshness asks whether the newest data is as new as it should be. There are two signals:
- **`freshness.watermark`:** Bronze's extract watermark against the game dates on the schedule before today. It
  is counted in **game dates**, not calendar days, so off days and the All-Star break never look stale.
- **`freshness.gold_load`:** `dbt source freshness` on `gold.fact_pitch` (`loaded_at`, set on insert and on every
  upsert that changes a row) and `gold.dim_game` (`updated_at`), compared with the database clock. `dim_player`
  has no freshness check, because a player is fetched once. No migration was needed: both timestamps already
  existed.

**Why season-aware.** Stale data is only a problem when new data should exist. From October to March a week-old
`max(loaded_at)` is correct. A check that fails all winter teaches people to ignore it.
[quality/freshness.py](quality/freshness.py) decides first, then runs dbt only when it makes sense:

| As of | State | Result |
|---|---|---|
| On or before the first scheduled game date | preseason | `skip`: "preseason, not checked" |
| After the first game date, up to 3 days after the last | in season | checked. The 3 grace days catch a missed final run |
| Later | offseason | `skip`: **"offseason, not checked"** (today's result) |

In season, the clock-based dbt check also needs games in the last 2 days; during the All-Star break nothing new
can be loaded, and the game-date watermark covers that period correctly.

Thresholds here are service levels, not measurements, because the pipeline runs once a day for yesterday's games:

| Signal | Pass | Warn | Error |
|---|---|---|---|
| Game dates behind the watermark | ≤ 1 (yesterday, before the morning run, is normal) | 2 (one missed run) | ≥ 3 |
| dbt `max(loaded_at)` age ([_sources.yml](dbt/models/staging/_sources.yml)) | < 36 h | ≥ 36 h | ≥ 60 h |

`dq.check_results.status` has a fourth value, `skip`, for "not applicable right now". Recording a pass for a check
that didn't run would be misleading.

### 5. dbt model contracts

The data contract (layer 1) protects the pipeline from the **producer**: its input. **dbt model contracts**
protect the **consumers** of the marts (dashboards, notebooks) from the pipeline itself: its output. With
`contract: {enforced: true}`, every mart's YAML lists each column with a `data_type`. Before building, dbt checks
that the SQL returns exactly those columns with exactly those types, and refuses to build otherwise.
- **Scope:** all five marts are enforced, 170 columns, including `mart_league_season`: the warn tests read it,
  so its shape matters as much as the others'.
- **Constraints:** the key columns also get `not_null` and `primary_key` constraints, created in PostgreSQL.

What a violation looks like (`games` declared `integer`, while `count(*)` returns `bigint`):

```text
Compilation Error in model mart_hitter_season
  This model has an enforced contract that failed.
  | column_name | definition_type | contract_type | mismatch_reason    |
  | games       | LONGINTEGER     | INTEGER       | data type mismatch |
```

dbt's default contract check also warns about every plain `numeric` column, because on some warehouses that type
means "round to an integer". PostgreSQL's unconstrained `numeric` keeps every digit, so a PostgreSQL-only override
([dbt/macros/get_empty_schema_sql.sql](dbt/macros/get_empty_schema_sql.sql)) drops that one warning.

### 6. Check results history

Every check writes one row per subject per run to **`dq.check_results`** (migration
[005](sql/005_create_dq.sql)):

| Column | Meaning |
|---|---|
| `run_id`, `run_at` | One id per job run |
| `check_name`, `layer`, `subject` | e.g. `completeness.missing_games`, `gold`, `2026-06-12` |
| `severity` | What a failure *means*: `error` or `warn` (fixed per check) |
| `status` | What *happened*: `pass`, `warn`, `fail`, `skip` |
| `observed`, `expected`, `details` | The measured value, the threshold, and machine-readable specifics (jsonb) |

**`dq.latest`** is the newest result per (check, subject): what is wrong *right now*. `check_results` keeps the
history: since when has it been wrong?

```sql
-- Everything currently not passing
SELECT check_name, subject, status, observed FROM dq.latest WHERE status IN ('warn', 'fail') ORDER BY check_name, subject;
-- The history of one day's completeness
SELECT run_at, status, observed FROM dq.check_results
WHERE check_name = 'completeness.missing_games' AND subject = '2026-06-12' ORDER BY run_at;
```

**Alerting (optional).** If `SLACK_WEBHOOK_URL` is set, a short summary is posted when any check fails or a
warning is **new**: the same check and subject weren't already warning last run, so a known warning isn't
repeated every day. Without the variable the summary is only logged. A failing webhook is logged, never raised.

### Thresholds and how they were measured: out of sample

A threshold measured on the same data it then checks passes that data **by construction**. The first version of
these ranges was measured on 2026 and, unsurprisingly, flagged nothing in 2026. To find out whether they actually
generalise, the **2025 regular season** was downloaded into its own Bronze partitions (184 dates, 712,528 pitches,
the same one request per date every 2.5 s), the thresholds were measured on **2025 only**, and 2026 was then
checked against them. Reproduce with [validation/measure_dq_thresholds.py](validation/measure_dq_thresholds.py):

```sh
docker compose run --rm --entrypoint python -v ./validation:/app/validation load   validation/measure_dq_thresholds.py --season 2025 --apply-to 2026
```

| Measure | 2025 (measured) | Threshold now in [gold_checks.py](quality/gold_checks.py) | 2026 (out of sample) | 2026 outside |
|---|---|---|---|---:|
| Pitches per game | 175–459, median 291, sd 34.06 | (scaled, below) | 201–456 | – |
| Pitches per inning played | min 23.0, Q1 30.67, Q3 35.22, max 52.55 | WARN outside **17.00–48.89** | 23.65–47.76 | **0 of 2,429 games** |
| Day z = (pitches − games × 291) / (34.06 × √games) | min −2.11, Q1 −0.50, Q3 0.93, max +2.44 | WARN outside **−4.80 to +5.24** | −1.95 to +3.11 | **0 of 184 days** |
| Final score from Gold vs official | 2,430 / 2,430 equal | ERROR on any difference | 2,429 / 2,429 | 0 |
| Bronze contract and drift (written from 2026) | 184 of 184 files pass, one schema | contract v1.0.0 | 184 of 184 | 0 |
| Type conformity / domain violations | 100% / 0 rows on every file | type = 99% of values; ERROR above 1% of rows | same | 0 |

**What the out-of-sample run found:**
- **No 2026 game or day falls outside the 2025-based ranges.** The ranges barely moved between seasons: the
  per-inning fences went from 17.56–48.67 (measured on 2026) to 17.00–48.89 (on 2025), and the day fences from
  −4.06/+4.65 to −4.80/+5.24. The closest 2026 calls are real baseball: PIT 9, HOU 11 on 2026-06-03 (47.76 per
  inning, 11 walks and HBPs in 8½ innings) and a 2-0 CWS@KC on 2026-04-10 (23.65).
- **One 2025 game is outside its own fences, and it is real baseball:** game 778370, SF 9, NYY 1 on 2025-04-11,
  "Completed Early: Rain" after 5½ innings. 289 pitches in a lopsided, shortened game gives 52.55 per inning. It
  shows up as the only volume WARN on 2025, which is the right outcome: unusual, worth a look, not an error.
  Keeping it in the measurement is fine: quartiles barely move for one value in 2,430, which is why fences are
  built on them rather than on the mean and standard deviation.
- **The contract held across seasons.** All 184 files of 2025 passed every drift class and value promise, with
  the same header and types as 2026. One 2025 pitch was quarantined by the row rules (`release_speed` out of
  range on 2025-09-14).
- **What this doesn't prove:** two seasons under the same rules (pitch clock, shift ban) agree. A rule change that
  moves pace of play would move these numbers, so the script is meant to be re-run before each season.

How sensitive is the day check? Losing 70% of a 15-game day gives z ≈ −23. Losing one whole game gives only
−2.2, inside the range, but that is exactly what `completeness.missing_games` catches. That's why the layers are
combined.

### Failure demos

Run for real with [demos/dq_failure_demos.sh](demos/dq_failure_demos.sh) on **copies**: the
`demo-bronze`/`demo-silver` buckets and a `statcast_demo` database. Real Bronze, Silver and Gold are never
written, and the script deletes the database and both buckets at the end (`KEEP_DEMO=1` keeps them). The copies
come from three real days, and demos 1–3 are **one pipeline run**, exactly the daily chain:

```sh
transform && load && dq all --start-date 2026-06-10 --end-date 2026-06-12
```

| Demo | Copy | Result |
|---|---|---|
| **Drift** | 2026-06-10 (4,573 rows), `at_bat_number` renamed to `at_bat_num` | **Isolated.** `FAIL schema_drift.missing_required: at_bat_number (renamed to at_bat_num?)`; log: *"1 day(s) isolated by the data contract (not written, reason in s3://demo-silver/_quarantine/): 2026-06-10"*. Manifest `dates: [06-11, 06-12], blocked: [06-10]`; transform exits **0**; **0 rows** for that day in Gold |
| **New column** | 2026-06-11 (1,968 rows) plus `pitch_clock_seconds` | `WARN schema_drift.new_column: pitch_clock_seconds`; loaded in the same run: **1,968 rows** |
| **Volume** | 2026-06-12: 70% of rows removed (2 games entirely, the rest at random), 1,341 of 4,469 left | Loaded in the same run (1,341 rows), then `FAIL completeness.missing_games: 2 of 15 played games have no pitches`; `WARN volume.day_pitches: z = −22.92, 31% of typical`; `WARN volume.game_pitches: 13 game(s) outside the range` (9.6–15.6 per inning) |
| **The gate** | `dq all` after load | `FAIL pipeline.isolated_partition [2026-06-10]: isolated by transform run cb759684: schema_drift.missing_required: at_bat_number (renamed to at_bat_num?)`, plus `missing_games: 15 of 15` for that day. **Pipeline exit code 1** |
| **Freshness, today** | 2026-12-02 | `skip` × 3: "offseason, not checked" |
| **Freshness, All-Star break** | as of 2026-07-15, watermark 2026-07-01 | `FAIL freshness.watermark: 11 game date(s) behind`; dbt check `skip`: "no games since 2026-07-12" |
| **Freshness, in season** | as of 2026-07-25, watermark 2026-07-01, load timestamps rewound in the copy | `FAIL freshness.watermark: 20 game date(s) behind`; `FAIL freshness.gold_load` on `fact_pitch` and `dim_game` (dbt: ERROR STALE) |

So the isolation works end to end: the renamed-column day was skipped, the other two days of the same run
reached Gold, and the run still finished red. Each demo's rows in `dq.check_results` (the demo database ends with
30 pass, 5 warn, 8 fail, 8 skip):

```text
layer  | check_name                    | subject         | status | observed
bronze | schema_drift.missing_required | 2026-06-10      | fail   | at_bat_number (renamed to at_bat_num?)
bronze | schema_drift.new_column       | 2026-06-10      | warn   | at_bat_num
bronze | schema_drift.new_column       | 2026-06-11      | warn   | pitch_clock_seconds
gold   | completeness.missing_games    | 2026-06-10      | fail   | 15 of 15 played games have no pitches
gold   | completeness.missing_games    | 2026-06-12      | fail   | 2 of 15 played games have no pitches
silver | pipeline.isolated_partition   | 2026-06-10      | fail   | isolated by transform run cb759684: schema_drift.missing_required: at_bat_number ...
gold   | volume.day_pitches            | 2026-06-10      | warn   | 0 pitches in 15 games (z = -33.09, 0% of typical)
gold   | volume.day_pitches            | 2026-06-12      | warn   | 1341 pitches in 15 games (z = -22.92, 31% of typical)
gold   | volume.game_pitches           | 2026-06-12      | warn   | 13 game(s) outside the range: 823211 (10.4/inning), ...
gold   | freshness.gold_load           | gold.fact_pitch | skip   | offseason, not checked
bronze | freshness.watermark           | statcast        | skip   | offseason, not checked
bronze | freshness.watermark           | statcast        | fail   | watermark 2026-07-01, 11 game date(s) behind (oldest 2026-07-02)
gold   | freshness.gold_load           | gold.fact_pitch | skip   | no games since 2026-07-12, so no new loads expected; not checked
bronze | freshness.watermark           | statcast        | fail   | watermark 2026-07-01, 20 game date(s) behind (oldest 2026-07-02)
gold   | freshness.gold_load           | gold.fact_pitch | fail   | newest load 3714.9 h old (max loaded_at = 2026-07-01 12:00:00+00:00)
gold   | freshness.gold_load           | gold.dim_game   | fail   | newest load 3714.9 h old (max updated_at = 2026-07-01 12:00:00+00:00)
```

### Full-season run

Every check on the real 2026 season. Transform reprocessed all 184 Bronze files through the contract; load
changed nothing (0 inserted, 0 updated, 0 deleted); then dbt build, `dq dbt-results` and `dq all`:

| Check | Pass | Warn | Fail | Skip |
|---|---:|---:|---:|---:|
| `schema_drift.*` (5 classes) and `contract.nullability` / `contract.domains`, per day | 184 each | 0 | 0 | 0 |
| `row_rules.quarantine` (per day) | 184 | 0 | 0 | 0 |
| `completeness.missing_games` / `unscheduled_games` / `final_score` | 184 each | 0 | 0 | 0 |
| `volume.game_pitches` / `volume.day_pitches` | 184 each | 0 | 0 | 0 |
| `freshness.watermark`, `freshness.gold_load` × 2 | 0 | 0 | 0 | 3 (offseason) |
| `dbt.model` (12, five with enforced contracts) / `dbt.test` (73) | 85 | 0 | 0 | 0 |

**No WARN or ERROR on the real season.** That deserves two honest caveats:
- **The volume ranges were first measured on this same season,** so 2026 passing them was true by construction.
  That is why they were re-measured on 2025 and re-checked on 2026: still no WARN (see
  [out of sample](#thresholds-and-how-they-were-measured-out-of-sample)).
- **The independent checks passed on their own merits:** contract, drift, completeness and score reconciliation
  against the official schedule.

What investigating did find:
- **The cancelled game counted as played.** A real pipeline bug: game 823490 on 2026-09-27. Fixed before this
  run (see Completeness).
- **Two schemas in `dq.schema_snapshots`.** The opening-day empty `days_since_prev_game` columns: real baseball,
  and unused by the pipeline.
- **The closest calls are real baseball too:**
  - Most pitches per inning: PIT 9, HOU 11 on 2026-06-03, with 11 walks and HBPs and 23 strikeouts in 8½ innings
    (47.76 per inning, fence 48.89).
  - Fewest: a 2-0 CWS@KC on 2026-04-10, with 14 strikeouts and 2 walks (23.65).
  - Most extreme days, with the 2025-based constants: z = +3.11 and −1.95, well inside −4.80 to +5.24.
- **Row rules:** they kept their 957 `slow_pitch` and 581 `unusual_spin` flags on kept rows. No row was
  quarantined, so `row_rules.quarantine` passed every day.

### Two seasons in Gold, one season per mart

2025 was loaded into Gold next to 2026 (Gold now holds 1,429,319 pitches and 4,859 games). That is only safe if
nothing that reads Gold can mix the seasons, so every reader was checked:

| Reader | Season scoping |
|---|---|
| dbt `stg_pitches`, `stg_games`, `assert_pitch_counts_reconcile` | `where extract(year from game_date) = {{ var('season') }}` (default 2026) |
| dbt `stg_players` | a name lookup, joined by player id; season-free by design |
| `dq gold` / `dq all` | the Gold games are read for `--season` only, and checked against that season's schedule |
| `load` | reads the schedule of every season in the dates it loads (it no longer takes `--season`) |
| [sql/analysis/sanity_checks.sql](sql/analysis/sanity_checks.sql) | `psql -v season=2025 ...`, default 2026 |

**The proof is a hash.** Each mart was hashed (`md5` of all rows, sorted) in two databases: the real one with
2025 in Gold, and a copy with every 2025 row deleted. All five marts were **identical** (league 1 row, hitters 662,
pitchers 868, arsenals 4,087, teams 30). The marts hold one season, picked by `var('season')`; to build 2025 marts,
run `dbt build --vars '{season: 2025}'` (it replaces the 2026 ones).

**A real bug the hash found.** The first comparison *differed*, and so did a rebuild of the copy, while two builds
of the same database matched. The cause was `sum()` over `real` (float4) wOBA values: PostgreSQL sums float4 in
float4, which keeps about 7 significant digits, so the league wOBA numerator (≈57,700) came out up to 23 short of
the exact 57,721.25 and depended on the physical row order. Rates rounded to 3 decimals mostly hid it (league
wOBA .316 either way), but a few pitchers' `woba_allowed` moved in the third decimal. The numerators are now
summed as `numeric`, which is exact, and the mart contracts declare them `numeric`.

### Running the checks

```sh
docker compose run --rm transform ...                  # contract + drift + row rules, recorded automatically
docker compose run --rm dq all                         # final gate: isolated days + completeness + volume + freshness
docker compose run --rm dq gold --start-date 2026-06-01 --end-date 2026-06-30
docker compose run --rm dq gold --season 2025               # another season in Gold, against its own schedule
docker compose run --rm dq freshness --as-of 2026-07-25    # simulate a date
docker compose run --rm dbt build && docker compose run --rm dq dbt-results
docker compose exec -T postgres psql -U statcast -d statcast \
  -c "SELECT check_name, subject, status, observed FROM dq.latest WHERE status <> 'pass'"
bash demos/dq_failure_demos.sh                         # the failure demos, on copies
```

`dq` exits with code 1 when any ERROR-severity check fails in that run, so the scheduler marks the run failed and
the alert fires. WARNs and skips never change the exit code.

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
Postponed games appear in the schedule twice, so only finished games count, and postponed or cancelled listings
are dropped even though the API marks them `Final` too.

### Silver: typed contract and dedupe
- **Contract first:** the file must pass the [data contract](#1-the-data-contract-the-shape-of-the-savant-csv)
  before anything is typed; Silver's columns and types are read from the same YAML file.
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
[sql/002_index_fact_pitch.sql](sql/002_index_fact_pitch.sql), [sql/003_add_qc_flags.sql](sql/003_add_qc_flags.sql),
[sql/004_add_run_scoring.sql](sql/004_add_run_scoring.sql), [sql/005_create_dq.sql](sql/005_create_dq.sql)),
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
prove the rerun is a no-op), runs the unit tests and the upsert/migration/dq integration tests against it, builds
and tests the dbt project (enforced model contracts included) on a one-day fixture, records the dbt results in
`dq.check_results`, runs `dbt source freshness`, then validates the Compose file and builds the images.

## Known limitations

These are documented gaps, measured against Savant and FanGraphs where possible, and left in place on purpose:

- **FIP is RA9-scaled, so it reads about 0.3–0.4 higher than FanGraphs.** Statcast has no earned-run flag, so the
  FIP constant uses league runs per 9 innings (4.548) instead of league ERA. Rankings and gaps between pitchers are
  unaffected; only the level shifts. An earned-run source (e.g. MLB Stats API box scores) would fix it.
- **Some xwOBA estimates are missing from the export.** A few batted balls have no
  `estimated_woba_using_speedangle` in the CSV; the marts fall back to the actual wOBA value for those, while
  Savant uses its own internal estimate. This explains the three hitters off by more than .005 in xwOBA
  (Spencer Steer −.008 with 16 such PAs, Sal Stewart −.006 with 12, Richie Palacios −.005 with 6). Savant's
  sprint-speed adjustment for weakly hit balls isn't in the export either.
- **One out is attributed to the wrong pitcher (Shane Baz, 180.0 IP vs Savant's 179.2).** On 2026-09-15 an out was
  made between Baz's last pitch and the reliever's first. Pitch-level data can't tell a runner thrown out on Baz's
  final play from a pickoff by the reliever, so the rule gives it to the pitcher of the previous pitch. Total outs
  are correct; only the split between the two pitchers is off by one.
- **Sal Frelick's wOBA is .007 above Savant's, unexplained.** It is the largest wOBA gap among the 246 hitters
  (the mean absolute gap is .0010). His PA count matches exactly and the error/fielder's-choice rule is applied
  (4 such PAs). Only 2 of his PAs had no `woba_value` in the export and were filled from the season weights, which
  is too few to account for the whole gap. His xwOBA (8 PAs without an estimate) is not the outlier. No cause has
  been found in the pitch-level data.

## Project structure

```text
common/                 shared code: env config, S3 helpers, polite HTTP client, watermark date logic, schedule parsing
extract/                extract_statcast.py: schedule + one Savant CSV per game date -> Bronze
contracts/              statcast_csv.yml: versioned data contract for the Savant CSV (columns, types, domains)
quality/                contract.py (contract + schema drift), gold_checks.py (completeness, volume),
                        freshness.py (season-aware), results.py (dq.check_results, alerts), run_checks.py (CLI)
transform/              build_silver.py: contract check, typing, dedupe, quality rules -> Silver Parquet + quarantine
                        quality_rules.py: every data-quality rule, threshold and severity in one config
load/                   migrate.py (versioned SQL migrations), load_postgres.py (players, games, pitch upserts)
sql/                    001_create_gold.sql ... 005_create_dq.sql: migrations, applied in order
sql/analysis/           sanity_checks.sql, explain_pitcher_date_range.sql, sabermetrics_leaderboards.sql
dbt/                    Phase 2 dbt project: models/{staging,intermediate,marts}, macros (stat formulas, tests),
                        tests (singular data tests), ci/ (one-day Gold fixture + loader for CI)
validation/             compare_savant.py: side-by-side check against Baseball Savant's leaderboards
                        compare_whiff_definitions.py: picks the whiff% definition by matching Savant's arsenal stats
                        measure_dq_thresholds.py: measures the volume thresholds on one season (2025), checks another (2026)
demos/                  dq_failure_demos.sh + prepare_dq_demos.py: the data-quality failure demos, on copies
tests/                  pytest (177): every quality rule and description value, the contract and each drift class,
                        completeness/volume/freshness logic, partition isolation, alerts, watermark logic, extraction with fakes,
                        upserts, qc_flags and the dq tables against PostgreSQL
.github/workflows/      CI: ruff + pytest (with a PostgreSQL service), dbt build on a fixture, Compose validation, image build
docker-compose.yml      RustFS, PostgreSQL, bucket setup, the extract / transform / load jobs, dbt and dq
```

## Roadmap

| Phase | Adds |
|---|---|
| **1. Batch warehouse** ✅ | Bronze/Silver/Gold, idempotent loads, quarantine, star schema, CI |
| **2. dbt sabermetrics** ✅ | Staging/intermediate/marts: wOBA, xwOBA, FIP, K−BB%, barrels, whiff%, CSW%, validated against Savant, 73 dbt tests |
| **3. Data quality** ✅ | Data contract, schema drift, completeness/volume/freshness checks, dbt model contracts, `dq.check_results` history, optional Slack alerts |
| 4. Streaming | Kafka for live pitch events and Spark Structured Streaming into the lake |
| 5. Lakehouse | Apache Iceberg tables (schema evolution, time travel) instead of plain Parquet partitions |
| 6. Cloud | Terraform-managed AWS: S3, RDS / Redshift, scheduled jobs |
| 7. Dashboard | Interactive pitcher/hitter analytics app on top of Gold, plus a data-quality dashboard on `dq` |

## Data sources

- [Baseball Savant Statcast search](https://baseballsavant.mlb.com/statcast_search) and
  [CSV column documentation](https://baseballsavant.mlb.com/csv-docs)
- [MLB Stats API](https://statsapi.mlb.com/api/v1/schedule?sportId=1&season=2026&gameType=R): schedule and people endpoints

Data © MLB Advanced Media. This is a personal educational project, not affiliated with MLB.
