-- Stream and ops rows for the dashboard smoke tests (tests/test_dashboard.py), on top of the CI fixture database
-- (dbt/ci/load_fixture.py + dbt build). Uses the fixture's busiest pitcher, so the pitcher page shows an alert.
-- Safe to rerun.

TRUNCATE stream.pitcher_velocity_windows, stream.velocity_alerts;
DELETE FROM ops.pipeline_runs WHERE dag_id = 'statcast_daily' AND run_id LIKE 'smoke__%';

WITH top AS (
    SELECT player_id FROM marts.mart_pitcher_season ORDER BY pitches_thrown DESC, player_id LIMIT 1
)
INSERT INTO stream.pitcher_velocity_windows
    (pitcher_id, pitch_type, window_start, window_end, game_pk, pitches, tracked_pitches, avg_speed, max_speed,
     avg_spin, baseline_speed, batch_id)
SELECT top.player_id, 'FF', ts, ts + interval '10 minutes', 1, 8, 8, speed, speed + 1.2, 2250, 96.0, 1
FROM top, (VALUES ('2026-03-27 23:10+00'::timestamptz, 96.1), ('2026-03-27 23:12+00', 95.4),
                  ('2026-03-27 23:14+00', 93.7)) AS w(ts, speed);

INSERT INTO stream.velocity_alerts
    (pitcher_id, pitch_type, window_start, window_end, game_pk, tracked_pitches, avg_speed, baseline_speed, drop_mph)
SELECT pitcher_id, pitch_type, window_start, window_end, game_pk, tracked_pitches, avg_speed, baseline_speed,
       baseline_speed - avg_speed
FROM stream.pitcher_velocity_windows
WHERE avg_speed <= baseline_speed - 2;

INSERT INTO ops.pipeline_runs
    (dag_id, run_id, run_type, game_date, as_of, duration_s, status, bronze_rows, silver_rows, gold_rows, marts_rows,
     freshness_lag_game_dates, checks_pass, checks_warn, checks_fail)
SELECT 'statcast_daily', 'smoke__2026-03-27', 'manual', '2026-03-27', '2026-03-28', 312, 'success', n, n, n,
       100, 0, 50, 0, 0
FROM (SELECT count(*)::int AS n FROM gold.fact_pitch WHERE game_date = '2026-03-27') AS c;
