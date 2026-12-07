-- 009: one flag for every automatic pitch, replacing 007's is_automatic_ball.
-- Savant exports automatic balls (automatic intentional walks, pitcher pitch-clock violations) and automatic
-- strikes (batter pitch-clock violations) as pitch rows, though nothing is thrown; the live feed has no pitch
-- event for them. Gold keeps the rows (the plate appearance's event can live on them) and flags them;
-- pitch-count metrics exclude them, plate-appearance metrics keep them.
--
-- Still a stored generated column, so it can't disagree with description. One ALTER, one table rewrite.
--
-- dbt's staging.stg_pitches view selects the old column, and PostgreSQL won't drop a column a view uses. The
-- view is dropped by name (not CASCADE, which could take unknown views with it); the next `dbt build`, which
-- always follows the load, recreates it on the new column. The intermediate models and marts are tables, so
-- they keep serving until then.
DROP VIEW IF EXISTS staging.stg_pitches;

ALTER TABLE gold.fact_pitch
    ADD COLUMN is_automatic_pitch boolean NOT NULL
        GENERATED ALWAYS AS (description IN ('automatic_ball', 'automatic_strike')) STORED,
    DROP COLUMN is_automatic_ball;

COMMENT ON COLUMN gold.fact_pitch.is_automatic_pitch IS
    'True for an automatic ball or strike (intentional walk, pitch-clock violation): a record, not a thrown pitch';
