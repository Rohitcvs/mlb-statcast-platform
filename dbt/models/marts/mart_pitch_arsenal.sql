with pitches as (

    select
        pitcher_id,
        pitch_type,
        mode() within group (order by pitch_name)                          as pitch_name,
        count(*)                                                           as pitches,
        round(avg(release_speed)::numeric, 1)                              as avg_velo,
        round(avg(release_spin_rate)::numeric, 0)                          as avg_spin,
        round(avg(horizontal_break_in), 1)                                 as avg_horizontal_break_in,
        round(avg(induced_vertical_break_in), 1)                           as avg_induced_vertical_break_in,
        count(*) filter (where is_swing)                                   as swings,
        count(*) filter (where is_whiff)                                   as whiffs,
        count(*) filter (where is_called_strike)                           as called_strikes,
        count(*) filter (where pitch_result_type = 'X')                    as balls_in_play,
        avg(xwoba) filter (where pitch_result_type = 'X')                  as xwoba_on_contact_raw
    from {{ ref('int_pitches') }}
    where is_thrown_pitch
    group by pitcher_id, pitch_type

)

select
    {{ var('season') }}                                                   as season,
    concat_ws('-', p.pitcher_id, p.pitch_type)                            as arsenal_id,
    p.pitcher_id                                                          as player_id,
    pl.player_name,
    pl.throws,
    p.pitch_type,
    p.pitch_name,
    p.pitches,
    {{ divide('p.pitches', 'sum(p.pitches) over (partition by p.pitcher_id)') }} as usage_pct,
    p.avg_velo,
    p.avg_spin,
    p.avg_horizontal_break_in,
    p.avg_induced_vertical_break_in,
    p.swings,
    p.whiffs,
    p.called_strikes,
    {{ divide('p.whiffs', 'p.swings') }}                                  as whiff_pct,
    {{ divide('p.called_strikes + p.whiffs', 'p.pitches') }}              as csw_pct,
    p.balls_in_play,
    round(p.xwoba_on_contact_raw::numeric, 3)                             as xwoba_on_contact
from pitches p
join {{ ref('stg_players') }} pl on pl.player_id = p.pitcher_id
