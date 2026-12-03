{#
    One row per ball put in play (type X), the denominator Savant uses for batted-ball rates.
    Fouls also carry exit velocity, but are not batted-ball events in hard-hit% / barrel% / exit velocity.
    Barrel = Savant's own launch_speed_angle code 6 (present on every tracked batted ball in the data),
    so MLB's barrel definition doesn't need to be re-implemented here.
#}
select
    pitch_id                                                    as bbe_id,
    pa_id,
    game_pk,
    game_date,
    batter_id,
    pitcher_id,
    batting_team,
    fielding_team,
    pitch_type,
    event,
    bb_type,
    launch_speed,
    launch_angle,
    launch_speed_angle,
    xwoba,
    launch_speed is not null                                    as is_tracked,
    coalesce(launch_speed >= {{ var('hard_hit_mph') }}, false)  as is_hard_hit,
    coalesce(launch_speed_angle = 6, false)                     as is_barrel
from {{ ref('int_pitches') }}
where pitch_result_type = 'X'
