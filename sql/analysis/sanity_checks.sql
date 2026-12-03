-- Sanity checks for one season. Run with:
--   docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/sanity_checks.sql
--   docker compose exec -T postgres psql -U statcast -d statcast -v season=2025 < sql/analysis/sanity_checks.sql
-- Gold can hold several seasons (2025 is loaded for out-of-sample validation), so every query filters on one.
-- (Lives under sql/analysis/, not sql/, so the migration runner never picks it up.)

\if :{?season}
\else
\set season 2026
\endif
\echo 'Season' :season

\echo '1) Top 10 pitchers by average four-seam fastball velocity (min 200 four-seamers)'
SELECT p.full_name AS pitcher,
       count(*) AS four_seamers,
       round(avg(f.release_speed)::numeric, 1) AS avg_mph,
       round(max(f.release_speed)::numeric, 1) AS max_mph
FROM gold.fact_pitch f
JOIN gold.dim_player p ON p.player_id = f.pitcher
WHERE f.pitch_type = 'FF'
  AND f.release_speed IS NOT NULL
  AND f.game_date BETWEEN make_date(:season, 1, 1) AND make_date(:season, 12, 31)
GROUP BY p.full_name
HAVING count(*) >= 200
ORDER BY avg_mph DESC
LIMIT 10;

\echo '2) Top 10 hitters by average exit velocity (min 100 batted balls)'
-- A batted ball here is a ball put in play (type X), the definition Savant leaderboards use.
-- Fouls also have exit velocity, but including them would reward hitters who foul off hard pitches.
SELECT p.full_name AS batter,
       count(*) AS batted_balls,
       round(avg(f.launch_speed)::numeric, 1) AS avg_exit_velo,
       round(max(f.launch_speed)::numeric, 1) AS max_exit_velo
FROM gold.fact_pitch f
JOIN gold.dim_player p ON p.player_id = f.batter
WHERE f.pitch_result_type = 'X'
  AND f.launch_speed IS NOT NULL
  AND f.game_date BETWEEN make_date(:season, 1, 1) AND make_date(:season, 12, 31)
GROUP BY p.full_name
HAVING count(*) >= 100
ORDER BY avg_exit_velo DESC
LIMIT 10;

\echo '3) Total pitches per team (thrown by that team''s pitchers, and seen by its hitters)'
-- Teams live on dim_game (star schema). The home team pitches in the top of the inning, the away team in the bottom.
WITH sides AS (
    SELECT CASE WHEN f.inning_topbot = 'Top' THEN g.home_team ELSE g.away_team END AS pitching_team,
           CASE WHEN f.inning_topbot = 'Top' THEN g.away_team ELSE g.home_team END AS batting_team
    FROM gold.fact_pitch f
    JOIN gold.dim_game g USING (game_pk)
    WHERE f.game_date BETWEEN make_date(:season, 1, 1) AND make_date(:season, 12, 31)
)
SELECT team, sum(thrown) AS pitches_thrown, sum(seen) AS pitches_seen
FROM (
    SELECT pitching_team AS team, 1 AS thrown, 0 AS seen FROM sides
    UNION ALL
    SELECT batting_team, 0, 1 FROM sides
) t
GROUP BY team
ORDER BY pitches_thrown DESC;
