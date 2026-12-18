"""Every SQL statement the dashboard runs, in one place.

The rule: the app displays numbers, it doesn't compute them. Each query selects mart columns as they are
(only filtering, ordering and joining names), so every number on screen traces to one column of one mart:

    pitcher season line   marts.mart_pitcher_season
    arsenal               marts.mart_pitch_arsenal
    velocity by game      marts.mart_pitcher_game_velocity
    hitter season line    marts.mart_hitter_season
    velocity windows      stream.pitcher_velocity_windows   (the Spark job's output)
    velocity alerts       stream.velocity_alerts
    pipeline health       ops.pipeline_runs, ops.freshness, dq.latest
"""

SEASON = "SELECT max(season) AS season FROM marts.mart_pitcher_season"

# ------------------------------------------------------------------------------------------------ pitchers

PITCHER_LIST = """
SELECT player_id, player_name, teams, pitches_thrown
FROM marts.mart_pitcher_season
ORDER BY pitches_thrown DESC, player_name
"""

PITCHER_SEASON = """
SELECT player_id, player_name, throws, teams, games, batters_faced, ip_display, pitches_thrown,
       k_pct, bb_pct, k_minus_bb_pct, fip, woba_allowed, xwoba_allowed, barrel_pct_allowed, hard_hit_pct_allowed,
       is_qualified
FROM marts.mart_pitcher_season
WHERE player_id = %s
"""

ARSENAL = """
SELECT pitch_type, pitch_name, pitches, usage_pct, avg_velo, avg_spin, avg_horizontal_break_in,
       avg_induced_vertical_break_in, whiff_pct, csw_pct, xwoba_on_contact
FROM marts.mart_pitch_arsenal
WHERE player_id = %s
ORDER BY pitches DESC
"""

VELOCITY_BY_GAME = """
SELECT game_date, game_pk, pitch_type, pitch_name, pitches, avg_velo, max_velo
FROM marts.mart_pitcher_game_velocity
WHERE player_id = %s AND avg_velo IS NOT NULL
ORDER BY game_date, pitch_type
"""

PITCHER_ALERTS = """
SELECT window_start, window_end, game_pk, pitch_type, tracked_pitches, avg_speed, baseline_speed, drop_mph
FROM stream.velocity_alerts
WHERE pitcher_id = %s
ORDER BY window_start DESC
"""

# ------------------------------------------------------------------------------------------------ hitters

HITTER_LIST = """
SELECT player_id, player_name, teams, pa
FROM marts.mart_hitter_season
ORDER BY pa DESC, player_name
"""

HITTER_SEASON = """
SELECT player_id, player_name, bats, teams, games, pa, ab, h, doubles, triples, hr, bb, so,
       avg, obp, slg, ops, iso, babip, woba, xwoba, k_pct, bb_pct, bbe, avg_exit_velo, barrel_pct, hard_hit_pct,
       is_qualified
FROM marts.mart_hitter_season
WHERE player_id = %s
"""

# ------------------------------------------------------------------------------------------------ leaderboards

HITTER_LEADERS = """
SELECT player_name, teams, pa, avg, obp, slg, ops, woba, xwoba, k_pct, bb_pct, barrel_pct, hard_hit_pct, hr
FROM marts.mart_hitter_season
WHERE pa >= %s
ORDER BY woba DESC NULLS LAST
"""

PITCHER_LEADERS = """
SELECT player_name, teams, ip_display, batters_faced, pitches_thrown, k_pct, bb_pct, k_minus_bb_pct, fip,
       xwoba_allowed, barrel_pct_allowed
FROM marts.mart_pitcher_season
WHERE pitches_thrown >= %s
ORDER BY k_minus_bb_pct DESC NULLS LAST
"""

PITCH_LEADERS = """
SELECT player_name, pitch_name, pitches, usage_pct, avg_velo, avg_spin, whiff_pct, csw_pct, xwoba_on_contact
FROM marts.mart_pitch_arsenal
WHERE pitches >= %s
ORDER BY whiff_pct DESC NULLS LAST
"""

# ------------------------------------------------------------------------------------------------ stream

STREAM_SUMMARY = """
SELECT count(*) AS windows, count(DISTINCT game_pk) AS games, count(DISTINCT pitcher_id) AS pitchers,
       min(window_start) AS first_window, max(window_end) AS last_window, max(updated_at) AS last_write
FROM stream.pitcher_velocity_windows
"""

RECENT_WINDOWS = """
SELECT w.window_start, w.window_end, w.game_pk, w.pitcher_id, p.full_name AS player_name, w.pitch_type, w.pitches,
       w.tracked_pitches, w.avg_speed, w.max_speed, w.baseline_speed, w.avg_spin, w.updated_at
FROM stream.pitcher_velocity_windows w
LEFT JOIN gold.dim_player p ON p.player_id = w.pitcher_id
ORDER BY w.window_end DESC, p.full_name
LIMIT %s
"""

STREAM_PITCHER_WINDOWS = """
SELECT window_start, pitch_type, avg_speed, baseline_speed, tracked_pitches
FROM stream.pitcher_velocity_windows
WHERE pitcher_id = %s AND avg_speed IS NOT NULL
ORDER BY window_start
"""

ALERTS = """
SELECT a.first_seen_at, p.full_name AS player_name, a.pitch_type, a.game_pk, a.window_start, a.window_end,
       a.tracked_pitches, a.avg_speed, a.baseline_speed, a.drop_mph
FROM stream.velocity_alerts a
LEFT JOIN gold.dim_player p ON p.player_id = a.pitcher_id
ORDER BY a.first_seen_at DESC
"""

STREAM_PITCHERS = """
SELECT w.pitcher_id, coalesce(p.full_name, w.pitcher_id::text) AS player_name,
       EXISTS (SELECT FROM stream.velocity_alerts a WHERE a.pitcher_id = w.pitcher_id) AS has_alert
FROM (SELECT DISTINCT pitcher_id FROM stream.pitcher_velocity_windows WHERE avg_speed IS NOT NULL) w
LEFT JOIN gold.dim_player p ON p.player_id = w.pitcher_id
ORDER BY has_alert DESC, player_name
"""

# ------------------------------------------------------------------------------------------------ health

LAST_RUN = """
SELECT dag_id, run_id, run_type, game_date, status, failed_tasks, recorded_at, duration_s, checks_pass, checks_warn,
       checks_fail, iceberg_snapshot_id
FROM ops.pipeline_runs
WHERE dag_id = 'statcast_daily'
ORDER BY recorded_at DESC, id DESC
LIMIT 1
"""

FRESHNESS = """
SELECT stale_game_dates, reason, newest_game_date, expected_game_date, as_of, last_run_at
FROM ops.freshness
"""

ROWS_BY_LAYER = """
SELECT DISTINCT ON (game_date) game_date, bronze_rows, silver_rows, gold_rows, marts_rows, status, recorded_at
FROM ops.pipeline_runs
WHERE bronze_rows IS NOT NULL
ORDER BY game_date DESC, recorded_at DESC
LIMIT %s
"""

RUN_HISTORY = """
SELECT recorded_at, game_date, run_type, status, array_to_string(failed_tasks, ', ') AS failed_tasks,
       round(duration_s::numeric / 60, 1) AS minutes, checks_fail
FROM ops.pipeline_runs
ORDER BY recorded_at DESC, id DESC
LIMIT %s
"""

DQ_SUMMARY = "SELECT status, count(*) AS checks FROM dq.latest GROUP BY status ORDER BY status"

DQ_NOT_PASSING = """
SELECT run_at, check_name, layer, subject, severity, status, observed
FROM dq.latest
WHERE status IN ('fail', 'warn')
ORDER BY (status = 'fail') DESC, run_at DESC
LIMIT 100
"""
