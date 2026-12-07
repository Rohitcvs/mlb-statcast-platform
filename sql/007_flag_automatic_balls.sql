-- 007: flag automatic balls in Gold.
-- Savant exports an automatic ball (an automatic intentional walk: four rows; a pitch-clock violation by the
-- pitcher: one row) as a pitch row with description 'automatic_ball'. Nothing is thrown. The live feed agrees:
-- those events are isPitch = false. The rows stay in Gold, as in Savant, because the plate appearance's event
-- (e.g. intent_walk) lives on them. Pitch-count metrics exclude them; plate-appearance metrics keep them.
--
-- A stored generated column: the database derives it from description, so the flag can't disagree with it and
-- the loader needs no change. Adding it rewrites the table once (about 1.4 million rows, a few seconds).
ALTER TABLE gold.fact_pitch
    ADD COLUMN is_automatic_ball boolean NOT NULL GENERATED ALWAYS AS (description = 'automatic_ball') STORED;

COMMENT ON COLUMN gold.fact_pitch.is_automatic_ball IS
    'True for an automatic ball (automatic intentional walk or pitch-clock violation): a record, not a thrown pitch';
