# Design decisions

How the pipeline is built and why. Back to the [README](../README.md).

## Layers

| Layer | Where | What's in it |
|---|---|---|
| **Bronze** | `s3://bronze/statcast/game_date=YYYY-MM-DD/statcast.csv` | The raw Savant CSV for each game date, byte-for-byte as downloaded, plus the MLB schedule and pipeline state |
| **Silver** | `s3://silver/statcast/game_date=YYYY-MM-DD/statcast.parquet` | 54 curated, typed, deduplicated columns as Parquet, plus `qc_flags` for data-quality warnings; impossible rows go to `s3://silver/_quarantine/` with a `reason` |
| **Gold** | PostgreSQL schema `gold` | Star schema: `fact_pitch` (one row per pitch, with `qc_flags`) plus `dim_player` and `dim_game` |
| **dbt** | PostgreSQL schemas `staging`, `intermediate`, `marts` | Season stats per hitter, pitcher, pitch type, team and league |
| **Data quality** | PostgreSQL schema `dq` | `check_results` (every check, every run), `latest` (current state), `schema_snapshots` (Bronze schema per day) |

## One Savant request per game date
Savant's CSV export **silently truncates at 25,000 rows**. I verified this: a 12-day request returned exactly
25,000 rows, keeping April 6–12 and dropping April 1–5 with no error. A busy day is about 4,800 pitches, so the
extractor asks for one day at a time (`game_date_gt` = `game_date_lt` = that day, regular season only). It also
treats any response at the cap as a failure. Each response is validated before it is stored: it must have the
pitch-level headers, every row must be for the requested date, and a day the schedule says had games can't be
empty. The client sends a descriptive User-Agent, waits at least 2.5 s between Savant requests, and retries
429/5xx with exponential backoff.

## Hive-style date partitions (`game_date=2026-03-28/`)
The partition value lives in the path, so:
- **Reprocessing is surgical.** Rerunning a day overwrites exactly one object per layer; nothing else is touched.
- **Readers can prune.** Spark, DuckDB, Athena and Trino understand `key=value` paths and skip partitions
  outside a date filter without opening them (useful in later phases).
- **It's self-describing.** You can see what a file holds from its path, which makes debugging and backfills simpler.

## Watermark + 3-day lookback
`s3://bronze/_state/statcast_watermark.json` stores the last game date a *fully successful* extract run covered.
A run with no dates re-reads from **two days before the watermark through yesterday**, because Statcast data is
corrected after games (pitch reclassifications, exit-velocity fixes, scoring changes). Two rules keep it safe:
- The watermark is written **only after every day in the run succeeds**. If day 5 of 7 fails, the next run retries all 7.
- It **never moves backwards**, so backfilling March doesn't make the next incremental run start over from March.

Days without games (the All-Star break, off days, rainout-only days) come from the MLB schedule and are skipped.
Postponed games appear in the schedule twice, so only finished games count, and postponed or cancelled listings
are dropped even though the API marks them `Final` too.

## Silver: typed contract and dedupe
- **Contract first:** the file must pass the [data contract](data-quality.md#1-the-data-contract-the-shape-of-the-savant-csv)
  before anything is typed; Silver's columns and types are read from the same YAML file.
- **Types** are enforced per column (nullable `Int64`, `Float64`, `string`, `date32`). A value that doesn't parse
  (`"fast"` in `release_speed`) is quarantined, not silently turned into NULL.
- **Dedupe** on the natural key `(game_pk, at_bat_number, pitch_number)`, keeping the last occurrence.
- **Idempotent writes:** each day's Parquet file is fully overwritten on every run, and a quarantine file that
  no longer applies is deleted.
- Parquet is columnar and compressed: a 3.2 MB day of CSV becomes a 265 KB Parquet file.

## Data quality: severity levels
Not every outlier is an error. The first version quarantined anything under 40 mph and removed 342 real pitches:
position players lobbing eephus pitches in blowouts. That left holes in at-bats and undercounted team pitch
totals. Rules now have two severities, all configured in one place,
[pipeline/transform/quality_rules.py](../pipeline/transform/quality_rules.py), with a comment explaining each threshold:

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

## Gold: star schema and upserts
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
- **Automatic pitches stay, flagged.** Savant exports automatic balls (automatic intentional walks, pitcher
  pitch-clock violations) and automatic strikes (batter pitch-clock violations) as pitch rows, though nothing is
  thrown. Gold keeps them as Savant does, because the plate appearance's event (e.g. `intent_walk`) can live on
  them. It flags them with `is_automatic_pitch`, a stored generated column (`sql/009`, which replaced 007's
  balls-only `is_automatic_ball`), so the flag can never disagree with `description`. That's 2,444 rows in 2025
  (2,348 balls, 96 strikes) and 2,309 in 2026 (2,217 balls, 92 strikes). Pitch-count metrics (pitches thrown,
  per-pitch-type counts, usage %) exclude them. They are never swings, whiffs or called strikes, so they're
  outside whiff% and CSW% too. PA, wOBA and every other plate-appearance metric include them. Both migrations
  left all five marts byte-identical, and the Savant validation unchanged.
  Migration 009 drops dbt's `staging.stg_pitches` view by name first, because PostgreSQL won't drop a column a
  view uses; the `dbt build` that always follows the load recreates it.

## Indexes
| Index | Serves |
|---|---|
| `PRIMARY KEY (game_pk, at_bat_number, pitch_number)` | Uniqueness, the upsert's conflict check, and lookups by game |
| `(pitcher, game_date)` | "All pitches by pitcher X between two dates": equality column first, range column second. Also covers pitcher-only filters, so no separate `pitcher` index is needed |
| `(batter, game_date)` | The same pattern for hitters |
| `(game_date)` | League-wide date ranges, and the loader's per-date delete step |
| `(game_date) WHERE cardinality(qc_flags) > 0` | Partial index over only the ~1,500 flagged pitches, for data-quality review |

Every index slows writes slightly and takes disk space, so each one maps to a query pattern above.

## Versioned migrations
Schema changes are numbered SQL files ([sql/001_create_gold.sql](../sql/001_create_gold.sql),
[sql/002_index_fact_pitch.sql](../sql/002_index_fact_pitch.sql), [sql/003_add_qc_flags.sql](../sql/003_add_qc_flags.sql),
[sql/004_add_run_scoring.sql](../sql/004_add_run_scoring.sql), [sql/005_create_dq.sql](../sql/005_create_dq.sql)),
applied in order by [pipeline/load/migrate.py](../pipeline/load/migrate.py). Migration 003 shows the point: a populated database
gained `qc_flags` with `ALTER TABLE … ADD COLUMN … DEFAULT '{}'`. That is a metadata-only change, so the 716k
existing rows weren't rewritten, and the next load filled in the flags.
Each migration runs in its own transaction together with its row in `public.schema_migrations`, so it is either
fully applied and recorded or not applied at all. The table also stores each file's SHA-256: editing an
already-applied migration fails loudly instead of letting databases drift apart. A PostgreSQL advisory lock stops
two loaders migrating at once.

## Reproducibility
Python packages and Docker images are pinned to exact versions. Config comes from environment variables with
localhost defaults ([pipeline/common/config.py](../pipeline/common/config.py), [.env.example](../.env.example)), so the
jobs also run outside Docker. CI runs ruff, applies every migration to an empty PostgreSQL service container (twice, to
prove the rerun is a no-op), runs the unit tests and the upsert/migration/dq integration tests against it, builds
and tests the dbt project (enforced model contracts included) on a one-day fixture, records the dbt results in
`dq.check_results`, runs `dbt source freshness`, then validates the Compose file and builds the images.
