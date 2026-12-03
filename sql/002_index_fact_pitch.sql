-- 002: indexes for the access patterns analysts actually use.
-- Kept in their own migration so the before/after effect is easy to see (README: "Indexes").

-- "All pitches by pitcher X between two dates": equality on pitcher, then a range on game_date.
-- Column order matters: equality column first, range column second. It also serves pitcher-only filters.
CREATE INDEX idx_fact_pitch_pitcher_date ON gold.fact_pitch (pitcher, game_date);

-- The same pattern from the hitter's side (spray charts, exit-velocity trends).
CREATE INDEX idx_fact_pitch_batter_date ON gold.fact_pitch (batter, game_date);

-- League-wide date-range scans and the loader's "delete pitches that vanished from this date" step.
CREATE INDEX idx_fact_pitch_game_date ON gold.fact_pitch (game_date);
