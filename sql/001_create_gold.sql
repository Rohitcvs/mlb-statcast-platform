-- 001: the Gold star schema. One fact table (a row per pitch) surrounded by descriptive dimensions.

CREATE SCHEMA IF NOT EXISTS gold;

-- Who: every pitcher and batter seen in the data. Names and handedness come from the MLB Stats API.
CREATE TABLE gold.dim_player (
    player_id        bigint PRIMARY KEY,           -- MLBAM id, the same id Statcast uses
    full_name        text        NOT NULL,
    throws           char(1),                       -- L / R
    bats             char(1),                       -- L / R / S (switch)
    primary_position text,
    updated_at       timestamptz NOT NULL DEFAULT now()
);

-- Where/when: one row per game.
CREATE TABLE gold.dim_game (
    game_pk    bigint PRIMARY KEY,
    game_date  date        NOT NULL,
    home_team  text        NOT NULL,
    away_team  text        NOT NULL,
    venue      text,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- What happened: one row per pitch. The primary key is the natural key from Statcast,
-- which is what makes INSERT ... ON CONFLICT upserts (and therefore reruns) safe.
CREATE TABLE gold.fact_pitch (
    game_pk                         bigint   NOT NULL REFERENCES gold.dim_game (game_pk),
    at_bat_number                   smallint NOT NULL,
    pitch_number                    smallint NOT NULL,
    game_date                       date     NOT NULL,
    pitcher                         bigint   NOT NULL REFERENCES gold.dim_player (player_id),
    batter                          bigint   NOT NULL REFERENCES gold.dim_player (player_id),
    catcher                         bigint,
    p_throws                        char(1),
    stand                           char(1),
    inning                          smallint,
    inning_topbot                   text,
    outs_when_up                    smallint,
    balls                           smallint,
    strikes                         smallint,
    home_score                      smallint,
    away_score                      smallint,
    on_1b                           bigint,
    on_2b                           bigint,
    on_3b                           bigint,
    pitch_type                      text,
    pitch_name                      text,
    release_speed                   real,
    effective_speed                 real,
    release_spin_rate               real,
    spin_axis                       real,
    release_extension               real,
    release_pos_x                   real,
    release_pos_z                   real,
    pfx_x                           real,
    pfx_z                           real,
    plate_x                         real,
    plate_z                         real,
    sz_top                          real,
    sz_bot                          real,
    zone                            smallint,
    pitch_result_type               char(1),        -- Statcast `type`: B / S / X
    description                     text,
    events                          text,
    bb_type                         text,
    launch_speed                    real,
    launch_angle                    real,
    launch_speed_angle              smallint,
    hit_distance                    real,
    xba                             real,           -- estimated_ba_using_speedangle
    xwoba                           real,           -- estimated_woba_using_speedangle
    woba_value                      real,
    woba_denom                      real,
    babip_value                     real,
    iso_value                       real,
    delta_run_exp                   real,
    loaded_at                       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (game_pk, at_bat_number, pitch_number)
);
