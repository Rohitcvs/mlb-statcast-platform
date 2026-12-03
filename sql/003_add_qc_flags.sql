-- 003: carry Silver's data-quality warnings into Gold.
-- qc_flags lists the WARN rules a pitch tripped (transform/quality_rules.py), e.g. {slow_pitch}.
-- Rows that broke an ERROR rule never reach Gold, so an empty array means "passed every check".

-- A constant default makes this a metadata-only change: existing rows are not rewritten (PostgreSQL 11+).
ALTER TABLE gold.fact_pitch ADD COLUMN qc_flags text[] NOT NULL DEFAULT '{}';

COMMENT ON COLUMN gold.fact_pitch.qc_flags IS
    'Data-quality warnings (WARN rules) for this pitch; empty when it passed every check';

-- Flagged pitches are about 0.2% of the table. A partial index covers only those rows, so
-- "show me the flagged pitches" is fast without paying to index the 99.8% that are clean.
CREATE INDEX idx_fact_pitch_flagged ON gold.fact_pitch (game_date) WHERE cardinality(qc_flags) > 0;
