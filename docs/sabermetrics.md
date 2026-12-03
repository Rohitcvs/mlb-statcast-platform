# Sabermetrics with dbt (Phase 2)

[dbt](https://docs.getdbt.com/) turns the Gold tables into season statistics with plain SQL `SELECT`s. dbt handles
build order, materialization, testing and documentation. The project lives in [dbt/](../dbt/) and runs as the `dbt`
Compose job.

## Why the models are layered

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

Stat formulas live in [dbt/macros/sabermetrics.sql](../dbt/macros/sabermetrics.sql). That is why team batting, player
batting and the league line are guaranteed to use identical definitions. `dbt docs generate` produces a browsable
site with every model, every column description (the formulas below), and the **lineage graph**: open the docs and click the graph icon at the bottom right to see `source → staging → intermediate → marts`:

```sh
docker compose run --rm dbt docs generate
docker compose run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8080   # http://localhost:8080
```

## The stats, in plain words

Rates are stored as fractions (`0.254` = 25.4%). *Qualified* follows MLB's batting/ERA title rules: hitters 502+
PA (3.1 per team game), pitchers 162+ IP (1 per team game). The marts keep everyone and flag `is_qualified`.

**Hitting** ([mart_hitter_season](../dbt/models/marts/mart_hitter_season.sql))

| Stat | Formula | What it tells you |
|---|---|---|
| AVG | H / AB | How often an at bat ends in a hit. |
| OBP | (H + BB + HBP) / (AB + BB + HBP + SF) | How often a hitter reaches base: avoiding outs is the core of offense. |
| SLG | TB / AB | Bases per at bat; rewards extra-base hits. |
| OPS | OBP + SLG | Popular quick summary; crude because it adds two different scales. |
| ISO | SLG − AVG = (TB − H) / AB | Raw power: extra bases per at bat. |
| BABIP | (H − HR) / (AB − K − HR + SF) | Average on balls in play. League ≈ .290; extreme values usually regress (luck, defense, speed). |
| K%, BB% | SO / PA, BB / PA | Strikeout and walk rates, per plate appearance. |
| **wOBA** | Σ woba_value / Σ woba_denom | Weighted on-base average. Every way of reaching base is weighted by the runs it is worth (a home run 2.0, a single 0.9, a walk 0.7 in 2026) on an OBP-like scale. It is the best single rate stat for offense. Savant stores each PA's weight in `woba_value`, so **no linear weights are hardcoded**: the season's weights come from the data ([int_woba_weights](../dbt/models/intermediate/int_woba_weights.sql)). |
| **xwOBA** | Σ xwOBA value / Σ woba_denom | *Expected* wOBA. Each batted ball is credited with what balls with its exit velocity and launch angle are usually worth (`estimated_woba_using_speedangle`), not its actual result. Walks, HBP and strikeouts keep their real value. Measures contact quality without defense, ballpark or luck. |
| wOBA − xwOBA | | Positive = results beat contact quality ("lucky", or a skill xwOBA misses such as elite speed); negative = unlucky. |
| Avg exit velocity | mean launch_speed on batted balls | How hard the ball comes off the bat. |
| Hard-hit% | BBE ≥ 95 mph / BBE | Share of batted balls hit 95+ mph. |
| Barrel% | barrels / BBE | A barrel is the ideal speed + angle combination (historically ≥ .500 AVG and 1.500 SLG). Uses Savant's own `launch_speed_angle = 6`, present on every tracked ball, rather than re-deriving MLB's formula. |

BBE (batted-ball event) = a ball put in play with tracked exit velocity. Fouls have exit velocity too, but aren't
batted-ball events, matching Savant.

**Pitching** ([mart_pitcher_season](../dbt/models/marts/mart_pitcher_season.sql))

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

**Pitch arsenal** ([mart_pitch_arsenal](../dbt/models/marts/mart_pitch_arsenal.sql)), per pitcher and pitch type

| Stat | Formula | What it tells you |
|---|---|---|
| Usage% | pitches of this type / all pitches thrown | Pitch mix. |
| Velocity, spin, movement | averages; movement = pfx × 12 (inches) | Induced vertical break: how much a pitch "rises" (fastballs) or drops (curveballs) vs. a spinless pitch. Horizontal break: arm-side run vs. glove-side sweep. |
| Whiff% | whiffs / swings | How often batters miss when they swing. A swing is a swinging strike, foul, foul tip, ball in play or bunt attempt; a whiff is a swinging strike, **foul tip**, missed bunt or bunt foul tip. Chosen by validation (below). |
| CSW% | (called strikes + whiffs) / pitches | How often a pitch wins outright. About .28–.30 is average. |
| xwOBA on contact | mean xwOBA on balls in play | How hard it gets hit when it's hit. |

**Teams** ([mart_team_season](../dbt/models/marts/mart_team_season.sql)) use the same macros: batting as the batting
team, pitching (`p_` columns) as the fielding team, plus runs scored/allowed, RA9 and run differential.

## Data tests

| Kind | Severity | What |
|---|---|---|
| Generic `unique` / `not_null` | error | Every model's key (14 unique, 33 not-null tests) |
| Generic `relationships` | error | Player and game ids resolve to `gold.dim_player` / `gold.dim_game` (9) |
| Generic `accepted_values` | error / **warn** | Codes such as B/S/X, Top/Bot, L/R/S; a new Statcast `event` value is a warning |
| Generic `between` (custom macro) | error | `outs_recorded` in 0–3, `runs_scored` in 0–4 per pitch |
| [assert_hitter_pa_reconciles](../dbt/tests/assert_hitter_pa_reconciles.sql) | error | Every hitter's PA = their rows in `int_plate_appearances`, and totals match |
| [assert_pitch_counts_reconcile](../dbt/tests/assert_pitch_counts_reconcile.sql) | error | Pitch totals in pitcher, team, arsenal and league marts = `gold.fact_pitch` |
| [assert_rate_stats_in_range](../dbt/tests/assert_rate_stats_in_range.sql) | error | Rate stats in [0, 1]. wOBA, SLG and ISO only from 50 PA, since one home run in one PA is a legitimate wOBA of 2.0 |
| League wOBA in .290–.340, BABIP in .270–.320, innings per game in 17–18.5 | **warn** | The league baseline looks like baseball |
| Qualified hitter with \|wOBA − xwOBA\| > .080 | **warn** | Unusual but possible: worth a look, not a failure |

Full season: **85 nodes (12 models + 73 tests): 85 pass, 0 warnings, 0 errors, 11 s** (37 s cold).

## Leaderboards and findings

Run [sql/analysis/sabermetrics_leaderboards.sql](../sql/analysis/sabermetrics_leaderboards.sql) for the full set.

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
