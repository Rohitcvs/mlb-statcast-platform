# Pipeline verification results

Phase 1 runs on the real 2026 season: idempotent reruns, full-season counts, the severity change and the index effect. Back to the [README](../README.md).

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
Those are real pitches, which led to the severity levels described under [Data quality](design-decisions.md#data-quality-severity-levels).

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
([sql/analysis/explain_pitcher_date_range.sql](../sql/analysis/explain_pitcher_date_range.sql)):

| | Plan | Buffers read | Execution time |
|---|---|---:|---:|
| Before | Parallel Seq Scan, 715,527 rows filtered out | 18,952 | 21.1 ms |
| After | Bitmap Index Scan on `idx_fact_pitch_pitcher_date` | 66 | **0.25 ms** |

**Sanity checks** ([sql/analysis/sanity_checks.sql](../sql/analysis/sanity_checks.sql)):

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
