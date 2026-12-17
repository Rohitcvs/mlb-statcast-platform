-- One row per pitcher, game and pitch type: velocity and spin game by game, for the dashboard's season chart.
-- Same filter and rounding as mart_pitch_arsenal, so the games add up to the season arsenal exactly
-- (tests/assert_game_velocity_reconciles.sql).
select
    {{ var('season') }}                                                   as season,
    concat_ws('-', p.pitcher_id, p.game_pk, p.pitch_type)                 as pitcher_game_pitch_id,
    p.pitcher_id                                                          as player_id,
    p.game_pk,
    p.game_date,
    p.pitch_type,
    mode() within group (order by p.pitch_name)                           as pitch_name,
    count(*)                                                              as pitches,
    count(p.release_speed)                                                as tracked_pitches,
    round(avg(p.release_speed)::numeric, 1)                               as avg_velo,
    round(max(p.release_speed)::numeric, 1)                               as max_velo,
    round(avg(p.release_spin_rate)::numeric, 0)                           as avg_spin
from {{ ref('int_pitches') }} p
where p.is_thrown_pitch
group by p.pitcher_id, p.game_pk, p.game_date, p.pitch_type
