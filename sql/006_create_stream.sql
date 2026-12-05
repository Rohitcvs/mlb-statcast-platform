-- Phase 4: results of the Spark Structured Streaming job (pipeline/stream/velocity_monitor.py).
-- Every table has a natural primary key and is written with INSERT ... ON CONFLICT DO UPDATE, so writing the same
-- micro-batch twice (a retry after a crash) leaves the same rows: the sink is idempotent.
CREATE SCHEMA IF NOT EXISTS stream;

-- One row per pitcher, pitch type and 10-minute event-time window (a new window every 2 minutes).
CREATE TABLE stream.pitcher_velocity_windows (
    pitcher_id      integer          NOT NULL,
    pitch_type      text             NOT NULL,  -- 'UN' when the feed has no pitch type
    window_start    timestamptz      NOT NULL,
    window_end      timestamptz      NOT NULL,
    game_pk         integer          NOT NULL,
    pitches         integer          NOT NULL,  -- every pitch in the window
    tracked_pitches integer          NOT NULL,  -- pitches with a measured speed (the alert's minimum applies here)
    avg_speed       double precision,
    max_speed       double precision,
    avg_spin        double precision,
    baseline_speed  double precision,           -- season average for this pitcher + pitch type (marts.mart_pitch_arsenal)
    batch_id        bigint           NOT NULL,  -- the micro-batch that last wrote the row
    updated_at      timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (pitcher_id, pitch_type, window_start)
);

-- Windows that meet the velocity_drop rule; kept in step with the window row (removed if it stops qualifying).
CREATE TABLE stream.velocity_alerts (
    pitcher_id      integer          NOT NULL,
    pitch_type      text             NOT NULL,
    window_start    timestamptz      NOT NULL,
    window_end      timestamptz      NOT NULL,
    game_pk         integer          NOT NULL,
    tracked_pitches integer          NOT NULL,
    avg_speed       double precision NOT NULL,
    baseline_speed  double precision NOT NULL,
    drop_mph        double precision NOT NULL,
    first_seen_at   timestamptz      NOT NULL DEFAULT now(),
    updated_at      timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (pitcher_id, pitch_type, window_start)
);

-- Running pitch count per pitcher per game, a second stateful aggregation used to reconcile with Gold.
CREATE TABLE stream.pitcher_game_pitches (
    game_pk     integer     NOT NULL,
    pitcher_id  integer     NOT NULL,
    pitches     integer     NOT NULL,
    batch_id    bigint      NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (game_pk, pitcher_id)
);
