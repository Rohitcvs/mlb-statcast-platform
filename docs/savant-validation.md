# Validation against Baseball Savant

Every player Savant lists, compared with the marts; and the whiff% definition chosen by matching Savant. Back to the [README](../README.md).

Last re-run on 2026-12-07, after Gold's automatic-pitch flag became `is_automatic_pitch` (automatic balls and
strikes, sql/009). All unchanged; the marts were byte-identical before and after:
- **Hitters:** PA matches for all 246; wOBA mean gap .0010 (max .007), xwOBA .0009 (max .008).
- **Pitchers:** K%, BB%, HR and batters faced match for all 46.
- **Whiff%:** 792 of 795 match under the chosen definition (790 before Slow Curves were mapped to Curveballs
  for the comparison; see below), the other 3 within 0.1 pp.
- **Pitch counts per pitcher and pitch type:** 795 of 795 match Savant's arsenal leaderboard, with Slow Curves
  (CS) counted as Curveballs (CU) as Savant does. The marts keep CS and CU apart.
- **CSW%:** Savant's arsenal export has no CSW% column, so it can't be checked against Savant. It is (called
  strikes + whiffs) / pitches thrown, and automatic pitches are none of those.


[scripts/validation/compare_savant.py](../scripts/validation/compare_savant.py) downloads Savant's 2026 expected-statistics and custom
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

### Whiff%: definition chosen by validation

Two questions decide whiff%: do bunt attempts count as swings, and is a foul tip (a ball barely tipped straight into
the catcher's mitt, which is a strike) a whiff? Instead of picking by reading,
[scripts/validation/compare_whiff_definitions.py](../scripts/validation/compare_whiff_definitions.py) computes whiff% four ways for
every pitcher + pitch type with 300+ thrown pitches and compares each to the `whiff_percent` column of Savant's 2026
pitch-arsenal leaderboard (published to one decimal place).

**Slow Curves are counted as Curveballs for this comparison only.** Savant's arsenal leaderboard folds Statcast's
Slow Curve (CS) into Curveball (CU); the marts keep them apart, like Statcast's pitch-level data. Before the
script mapped CS to CU, 4 pitch counts differed (all curveballs, ours lower by exactly the pitcher's CS count:
Gray 2, Lugo 64, Peralta 28, McLean 4). With the mapping, **pitch counts match Savant for 795 of 795**, and two
more whiff% values match exactly (those curveballs were being compared without their slow curves).

| Definition | Exact match | Mean diff | Mean \|diff\| | Max \|diff\| |
|---|---:|---:|---:|---:|
| **Bunts are swings, foul tips are whiffs (chosen)** | **792 / 795** | **−0.00 pp** | **0.00 pp** | 0.1 pp |
| Bunts excluded, foul tips are whiffs | 307 / 795 | +0.05 pp | 0.13 pp | 0.9 pp |
| Bunts are swings, foul tips are not whiffs (first build) | 19 / 795 | −2.30 pp | 2.30 pp | 6.7 pp |
| Bunts excluded, foul tips are not whiffs | 9 / 795 | −2.25 pp | 2.25 pp | 6.5 pp |

The 3 that don't match exactly are off by 0.1 pp, one rounding step of Savant's one-decimal figures.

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
