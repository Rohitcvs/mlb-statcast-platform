# Known limitations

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
