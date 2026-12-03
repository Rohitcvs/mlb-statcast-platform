# Data-quality failure demos and the full-season run

Back to the [README](../README.md) · [Data quality](data-quality.md).

## Failure demos

Run for real with [scripts/demos/dq_failure_demos.sh](../scripts/demos/dq_failure_demos.sh) on **copies**: the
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


## Full-season run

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
  [out of sample](data-quality.md#thresholds-and-how-they-were-measured-out-of-sample)).
- **The independent checks passed on their own merits:** contract, drift, completeness and score reconciliation
  against the official schedule.

What investigating did find:
- **The cancelled game counted as played.** A real pipeline bug: game 823490 on 2026-09-27. Fixed before this
  run (see [Completeness](data-quality.md#3-completeness-and-volume)).
- **Two schemas in `dq.schema_snapshots`.** The opening-day empty `days_since_prev_game` columns: real baseball,
  and unused by the pipeline.
- **The closest calls are real baseball too:**
  - Most pitches per inning: PIT 9, HOU 11 on 2026-06-03, with 11 walks and HBPs and 23 strikeouts in 8½ innings
    (47.76 per inning, fence 48.89).
  - Fewest: a 2-0 CWS@KC on 2026-04-10, with 14 strikeouts and 2 walks (23.65).
  - Most extreme days, with the 2025-based constants: z = +3.11 and −1.95, well inside −4.80 to +5.24.
- **Row rules:** they kept their 957 `slow_pitch` and 581 `unusual_spin` flags on kept rows. No row was
  quarantined, so `row_rules.quarantine` passed every day.
