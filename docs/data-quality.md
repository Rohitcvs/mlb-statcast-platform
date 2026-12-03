# Data quality (Phase 3)

Phases 1 and 2 judge single rows (quarantine, `qc_flags`) and test the marts. Phase 3 checks the data **as a
whole**: is each file shaped the way the pipeline expects, is every game there, is the amount plausible, is it
recent enough? It also keeps a **history** of every check result in PostgreSQL. Every threshold was measured on
real data, not guessed, and then tested **out of sample**: the volume ranges come from the 2025 season and were
checked against 2026; the contract was written from 2026 and checked against 2025.

## Layers of protection

Each layer catches what the others can't see. A contract can't know that a game is missing, and a completeness
check can't know that a pitch speed is impossible.

| # | Layer | Runs in | Catches | On failure |
|---|---|---|---|---|
| 1 | **Data contract** ([pipeline/quality/contracts/statcast_csv.yml](../pipeline/quality/contracts/statcast_csv.yml)) | transform, before Silver | The file's shape: columns, types, nullability, allowed values | ERROR stops that day |
| 2 | **Schema drift** ([pipeline/quality/contract.py](../pipeline/quality/contract.py)) | transform, before Silver | Columns missing, renamed, retyped or new compared with the contract | ERROR stops the day, WARN keeps loading |
| 3 | **Row rules with severity** (Phase 1, [pipeline/transform/quality_rules.py](../pipeline/transform/quality_rules.py)) | transform | An impossible or unusual value in one row | Quarantine the row, or flag it |
| 4 | **Completeness, volume, freshness** ([pipeline/quality/gold_checks.py](../pipeline/quality/gold_checks.py), [pipeline/quality/freshness.py](../pipeline/quality/freshness.py)) | `dq` job after load | Missing or extra games, partial days, stale data | ERROR / WARN |
| 5 | **dbt tests and model contracts** | `dbt build` | Wrong stats; a mart whose columns or types changed | The build fails (or warns) |
| 6 | **Validation against Savant** ([scripts/validation/](../scripts/validation/)) | on demand | Wrong definitions (wOBA convention, whiff%) | Investigate and fix |

All results from layers 1–5 land in `dq.check_results`.

## 1. The data contract: the shape of the Savant CSV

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

## 2. Schema drift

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

### Partition-level isolation: good partitions flow, bad ones are isolated, the run still fails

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

### The daily runner: the gate always runs

[scripts/run_daily.sh](../scripts/run_daily.sh) runs the chain. A plain `a && b && dq all` has a hole: if extract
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

The behaviour is tested with a fake `docker` on the PATH ([tests/test_run_daily.py](../tests/test_run_daily.py)):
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

## 3. Completeness and volume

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

## 4. Freshness, season-aware

Freshness asks whether the newest data is as new as it should be. There are two signals:
- **`freshness.watermark`:** Bronze's extract watermark against the game dates on the schedule before today. It
  is counted in **game dates**, not calendar days, so off days and the All-Star break never look stale.
- **`freshness.gold_load`:** `dbt source freshness` on `gold.fact_pitch` (`loaded_at`, set on insert and on every
  upsert that changes a row) and `gold.dim_game` (`updated_at`), compared with the database clock. `dim_player`
  has no freshness check, because a player is fetched once. No migration was needed: both timestamps already
  existed.

**Why season-aware.** Stale data is only a problem when new data should exist. From October to March a week-old
`max(loaded_at)` is correct. A check that fails all winter teaches people to ignore it.
[pipeline/quality/freshness.py](../pipeline/quality/freshness.py) decides first, then runs dbt only when it makes sense:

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
| dbt `max(loaded_at)` age ([_sources.yml](../dbt/models/staging/_sources.yml)) | < 36 h | ≥ 36 h | ≥ 60 h |

`dq.check_results.status` has a fourth value, `skip`, for "not applicable right now". Recording a pass for a check
that didn't run would be misleading.

## 5. dbt model contracts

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
([dbt/macros/get_empty_schema_sql.sql](../dbt/macros/get_empty_schema_sql.sql)) drops that one warning.

## 6. Check results history

Every check writes one row per subject per run to **`dq.check_results`** (migration
[005](../sql/005_create_dq.sql)):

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

## Thresholds and how they were measured: out of sample

A threshold measured on the same data it then checks passes that data **by construction**. The first version of
these ranges was measured on 2026 and, unsurprisingly, flagged nothing in 2026. To find out whether they actually
generalise, the **2025 regular season** was downloaded into its own Bronze partitions (184 dates, 712,528 pitches,
the same one request per date every 2.5 s), the thresholds were measured on **2025 only**, and 2026 was then
checked against them. Reproduce with [scripts/validation/measure_dq_thresholds.py](../scripts/validation/measure_dq_thresholds.py):

```sh
docker compose run --rm --entrypoint python -v ./scripts:/app/scripts load \
  scripts/validation/measure_dq_thresholds.py --season 2025 --apply-to 2026
```

| Measure | 2025 (measured) | Threshold now in [gold_checks.py](../pipeline/quality/gold_checks.py) | 2026 (out of sample) | 2026 outside |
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

## Two seasons in Gold, one season per mart

2025 was loaded into Gold next to 2026 (Gold now holds 1,429,319 pitches and 4,859 games). That is only safe if
nothing that reads Gold can mix the seasons, so every reader was checked:

| Reader | Season scoping |
|---|---|
| dbt `stg_pitches`, `stg_games`, `assert_pitch_counts_reconcile` | `where extract(year from game_date) = {{ var('season') }}` (default 2026) |
| dbt `stg_players` | a name lookup, joined by player id; season-free by design |
| `dq gold` / `dq all` | the Gold games are read for `--season` only, and checked against that season's schedule |
| `load` | reads the schedule of every season in the dates it loads (it no longer takes `--season`) |
| [sql/analysis/sanity_checks.sql](../sql/analysis/sanity_checks.sql) | `psql -v season=2025 ...`, default 2026 |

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

## Running the checks

```sh
docker compose run --rm transform ...                  # contract + drift + row rules, recorded automatically
docker compose run --rm dq all                         # final gate: isolated days + completeness + volume + freshness
docker compose run --rm dq gold --start-date 2026-06-01 --end-date 2026-06-30
docker compose run --rm dq gold --season 2025               # another season in Gold, against its own schedule
docker compose run --rm dq freshness --as-of 2026-07-25    # simulate a date
docker compose run --rm dbt build && docker compose run --rm dq dbt-results
docker compose exec -T postgres psql -U statcast -d statcast \
  -c "SELECT check_name, subject, status, observed FROM dq.latest WHERE status <> 'pass'"
bash scripts/demos/dq_failure_demos.sh                         # the failure demos, on copies
```

`dq` exits with code 1 when any ERROR-severity check fails in that run, so the scheduler marks the run failed and
the alert fires. WARNs and skips never change the exit code.
