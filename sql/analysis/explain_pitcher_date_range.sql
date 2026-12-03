-- EXPLAIN ANALYZE before/after the (pitcher, game_date) index, without permanently changing anything:
-- the "before" plan runs inside a transaction that drops the indexes and is then rolled back
-- (DROP INDEX is transactional in PostgreSQL).
--   docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/explain_pitcher_date_range.sql
-- Each query runs twice and the second (warm-cache) plan is the one to compare.

-- 694819 = Jacob Misiorowski, a starter with plenty of pitches in the window.
\set query 'SELECT game_date, pitch_type, release_speed, release_spin_rate FROM gold.fact_pitch WHERE pitcher = 694819 AND game_date BETWEEN DATE ''2026-05-01'' AND DATE ''2026-06-30'''

\echo '=== BEFORE: no secondary indexes (only the primary key)'
BEGIN;
DROP INDEX gold.idx_fact_pitch_pitcher_date, gold.idx_fact_pitch_batter_date, gold.idx_fact_pitch_game_date;
EXPLAIN (ANALYZE, BUFFERS) :query;
EXPLAIN (ANALYZE, BUFFERS) :query;
ROLLBACK;

\echo '=== AFTER: idx_fact_pitch_pitcher_date (pitcher, game_date)'
EXPLAIN (ANALYZE, BUFFERS) :query;
EXPLAIN (ANALYZE, BUFFERS) :query;
