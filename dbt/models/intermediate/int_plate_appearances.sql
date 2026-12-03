{#
    One row per plate appearance: the pitch with a non-null `event` ends the PA.
    `truncated_pa` is excluded: the inning ended on the bases (e.g. caught stealing) before the PA finished,
    so the batter didn't complete a plate appearance.
#}
with pa as (

    select p.*, w.woba_weight
    from {{ ref('int_pitches') }} p
    left join {{ ref('int_woba_weights') }} w using (event)
    where p.event is not null
      and p.event <> 'truncated_pa'

),

denominators as (

    select
        *,
        -- Savant leaves woba_denom empty on intentional walks and gives sacrifice bunts 0: both are excluded
        -- from wOBA, as in the standard formula (AB + BB - IBB + SF + HBP). Every other PA counts.
        coalesce(woba_denom, case when event in ('intent_walk', 'sac_bunt', 'sac_bunt_double_play') then 0 else 1 end)
            as woba_denom_filled
    from pa

)

select
    pa_id,
    game_pk,
    game_date,
    at_bat_number,
    batter_id,
    pitcher_id,
    batting_team,
    fielding_team,
    inning,
    stand,
    p_throws,
    event,
    pitch_number                                                         as pitches_in_pa,
    woba_value,
    woba_denom_filled                                                    as woba_denom,
    woba_denom is null and woba_denom_filled = 1                         as is_woba_imputed,
    -- Reaching on an error or a fielder's choice is an out in wOBA (FanGraphs and Savant's leaderboards).
    -- Savant's per-pitch woba_value credits them 0.9 like a single (the original "The Book" convention), which
    -- would inflate wOBA by about .007; it stays in the denominator either way.
    case
        when woba_denom_filled = 0 or event in ('field_error', 'fielders_choice') then 0
        else coalesce(woba_value, woba_weight, 0)
    end                                                                  as woba_numerator,
    -- Expected wOBA per PA (Savant's method): estimated_woba_using_speedangle on batted balls, the actual
    -- wOBA value on walks, HBP and strikeouts (Savant already fills xwoba that way). Where the export has no
    -- estimate (untracked batted ball), fall back to the actual value.
    case when woba_denom_filled = 1 then coalesce(xwoba, woba_value, woba_weight, 0) else 0 end as xwoba_numerator,
    babip_value,
    iso_value,
    event in ('single', 'double', 'triple', 'home_run')                  as is_hit,
    event in ('walk', 'intent_walk')                                     as is_walk,
    event in ('strikeout', 'strikeout_double_play')                      as is_strikeout,
    event in ('sac_fly', 'sac_fly_double_play')                          as is_sac_fly,
    event in ('sac_bunt', 'sac_bunt_double_play')                        as is_sac_bunt,
    event not in ('walk', 'intent_walk', 'hit_by_pitch', 'sac_fly', 'sac_fly_double_play',
                  'sac_bunt', 'sac_bunt_double_play', 'catcher_interf')  as is_at_bat,
    case event when 'single' then 1 when 'double' then 2 when 'triple' then 3 when 'home_run' then 4 else 0 end
                                                                         as total_bases,
    pitch_result_type = 'X'                                              as is_ball_in_play,
    bb_type,
    launch_speed,
    launch_angle,
    launch_speed_angle,
    xwoba
from denominators
