-- 008: the per-game pitch count gets a bounded state (pipeline/stream/velocity_monitor.py, day_counts).
-- The Spark query now groups by a 1-day event-time window ("baseball day", starting 10:00 UTC) as well as game
-- and pitcher, so the watermark can drop a finished day's state. The day is part of the key: a suspended game
-- resumed on a later day gets a second row instead of overwriting the first.
--
-- The table holds derived output only: the new query starts from its own checkpoint and rebuilds it from
-- Kafka, so it is recreated rather than migrated.
DROP TABLE stream.pitcher_game_pitches;

CREATE TABLE stream.pitcher_game_pitches (
    baseball_day date        NOT NULL,  -- start of the day window (10:00 UTC), i.e. the US date of the game
    game_pk      integer     NOT NULL,
    pitcher_id   integer     NOT NULL,
    pitches      integer     NOT NULL,
    batch_id     bigint      NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (baseball_day, game_pk, pitcher_id)
);
