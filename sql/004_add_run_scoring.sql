-- 004: score of the batting team before and after each pitch.
-- Statcast has no earned runs, so Phase 2 (dbt) derives runs scored from these columns:
-- runs in a half-inning = post_bat_score on its last pitch - bat_score on its first pitch.
-- Nullable with no default: existing rows get NULL until the next load fills them in.

ALTER TABLE gold.fact_pitch
    ADD COLUMN bat_score smallint,
    ADD COLUMN post_bat_score smallint;

COMMENT ON COLUMN gold.fact_pitch.bat_score IS 'Batting team score before the pitch';
COMMENT ON COLUMN gold.fact_pitch.post_bat_score IS 'Batting team score after the play on this pitch';
