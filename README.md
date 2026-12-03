# MLB Statcast Data Platform

A batch data warehouse that loads every pitch of the 2026 MLB regular season (over 700,000 pitches, each with
velocity, spin, movement, location and batted-ball data) from Baseball Savant into a PostgreSQL star schema,
through Bronze, Silver and Gold layers, then computes sabermetrics (wOBA, xwOBA, FIP, whiff%, barrels...)
with dbt and validates them against Baseball Savant's published leaderboards.

- **Phase 1, batch warehouse:** idempotent Bronze → Silver → Gold loads; late Statcast corrections are picked up
  automatically; impossible rows are quarantined and unusual ones flagged.
- **Phase 2, [sabermetrics with dbt](#sabermetrics-phase-2-dbt):** staging → intermediate → marts with 73 data
  tests. Player plate appearances match Savant exactly, and pitcher K%, BB%, HR and batters faced match exactly.

**Stack:** Python 3.12 · pandas / PyArrow · PostgreSQL 17 · dbt Core · RustFS (S3-compatible object storage) ·
Docker Compose · pytest · GitHub Actions

## What it does

| Layer | Where | What's in it |
|---|---|---|
| **Bronze** | `s3://bronze/statcast/game_date=YYYY-MM-DD/statcast.csv` | The raw Savant CSV for each game date, byte-for-byte as downloaded, plus the MLB schedule and pipeline state |
| **Silver** | `s3://silver/statcast/game_date=YYYY-MM-DD/statcast.parquet` | 54 curated, typed, deduplicated columns as Parquet, plus `qc_flags` for data-quality warnings; impossible rows go to `s3://silver/_quarantine/` with a `reason` |
| **Gold** | PostgreSQL schema `gold` | Star schema: `fact_pitch` (one row per pitch, with `qc_flags`) plus `dim_player` and `dim_game` |
| **dbt** | PostgreSQL schemas `staging`, `intermediate`, `marts` | Season stats per hitter, pitcher, pitch type, team and league |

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

    subgraph dbt[dbt · Phase 2]
        STG[staging<br/>views]
        INT[intermediate<br/>pitches · PAs · batted balls]
        MART[marts<br/>hitter · pitcher · arsenal · team · league]
    end
    FACT --> STG
    DP --> STG
    DG --> STG
    STG --> INT --> MART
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

# Phase 2: build and test the sabermetrics marts (about 15 s), then browse the docs and lineage graph
docker compose --profile jobs build dbt
docker compose run --rm dbt build
docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/sabermetrics_leaderboards.sql
docker compose run --rm dbt docs generate
docker compose run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8080   # http://localhost:8080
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
[sql/002_index_fact_pitch.sql](sql/002_index_fact_pitch.sql), [sql/003_add_qc_flags.sql](sql/003_add_qc_flags.sql),
[sql/004_add_run_scoring.sql](sql/004_add_run_scoring.sql)),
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
transform/              build_silver.py: typing, dedupe, quality rules -> Silver Parquet + quarantine
                        quality_rules.py: every data-quality rule, threshold and severity in one config
load/                   migrate.py (versioned SQL migrations), load_postgres.py (players, games, pitch upserts)
sql/                    001_create_gold.sql ... 004_add_run_scoring.sql: migrations, applied in order
sql/analysis/           sanity_checks.sql, explain_pitcher_date_range.sql, sabermetrics_leaderboards.sql
dbt/                    Phase 2 dbt project: models/{staging,intermediate,marts}, macros (stat formulas, tests),
                        tests (singular data tests), ci/ (one-day Gold fixture + loader for CI)
validation/             compare_savant.py: side-by-side check against Baseball Savant's leaderboards
                        compare_whiff_definitions.py: picks the whiff% definition by matching Savant's arsenal stats
tests/                  pytest: every quality rule and description value, watermark logic, extraction with fakes,
                        upserts and qc_flags against PostgreSQL
.github/workflows/      CI: ruff + pytest (with a PostgreSQL service), dbt build on a fixture, Compose validation, image build
docker-compose.yml      RustFS, PostgreSQL, bucket setup, and the extract / transform / load jobs
```

## Roadmap

| Phase | Adds |
|---|---|
| **1. Batch warehouse** ✅ | Bronze/Silver/Gold, idempotent loads, quarantine, star schema, CI |
| **2. dbt sabermetrics** ✅ | Staging/intermediate/marts: wOBA, xwOBA, FIP, K−BB%, barrels, whiff%, CSW%, validated against Savant, 73 dbt tests |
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
