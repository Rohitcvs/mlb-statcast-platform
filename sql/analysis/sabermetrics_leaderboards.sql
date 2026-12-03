-- Phase 2 leaderboards from the dbt marts. Run after `docker compose run --rm dbt build`:
--   docker compose exec -T postgres psql -U statcast -d statcast < sql/analysis/sabermetrics_leaderboards.sql

\echo '1) Top 10 qualified hitters by wOBA (502+ PA)'
SELECT player_name, teams, pa, avg, obp, slg, woba, xwoba, woba_minus_xwoba, barrel_pct
FROM marts.mart_hitter_season WHERE is_qualified ORDER BY woba DESC LIMIT 10;

\echo '2) Top 10 qualified pitchers by FIP (162+ IP; RA9-scaled)'
SELECT player_name, teams, ip_display AS ip, k_pct, bb_pct, k_minus_bb_pct, hr, fip, xwoba_allowed
FROM marts.mart_pitcher_season WHERE is_qualified ORDER BY fip LIMIT 10;

\echo '3) Top 10 pitches by whiff% (min 300 thrown)'
SELECT player_name, pitch_type, pitch_name, pitches, usage_pct, avg_velo, swings, whiff_pct, csw_pct, xwoba_on_contact
FROM marts.mart_pitch_arsenal WHERE pitches >= 300 ORDER BY whiff_pct DESC LIMIT 10;

\echo '4) Luckiest and unluckiest qualified hitters (wOBA - xwOBA)'
(SELECT 'luckiest' AS side, player_name, pa, woba, xwoba, woba_minus_xwoba
 FROM marts.mart_hitter_season WHERE is_qualified ORDER BY woba_minus_xwoba DESC LIMIT 5)
UNION ALL
(SELECT 'unluckiest', player_name, pa, woba, xwoba, woba_minus_xwoba
 FROM marts.mart_hitter_season WHERE is_qualified ORDER BY woba_minus_xwoba ASC LIMIT 5);

\echo '5) Teams by run differential'
SELECT team, runs_scored, runs_allowed, run_differential, woba, p_xwoba_allowed, fip, ra9
FROM marts.mart_team_season ORDER BY run_differential DESC LIMIT 10;
