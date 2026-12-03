with pa_totals as (

    select pitcher_id, {{ pa_counting_stats() }}
    from {{ ref('int_plate_appearances') }}
    group by pitcher_id

),

pitches as (

    select
        pitcher_id,
        string_agg(distinct fielding_team, '/' order by fielding_team) as teams,
        count(distinct game_pk)                                        as games,
        count(*)                                                       as pitch_records,
        count(*) filter (where is_thrown_pitch)                        as pitches_thrown,
        sum(outs_recorded)                                             as outs_recorded
    from {{ ref('int_pitches') }}
    group by pitcher_id

),

batted as (

    select pitcher_id, {{ batted_ball_stats() }}
    from {{ ref('int_batted_balls') }}
    group by pitcher_id

),

league as (

    select fip_constant from {{ ref('mart_league_season') }}

)

select
    {{ var('season') }}                                               as season,
    pitches.pitcher_id                                                as player_id,
    pl.player_name,
    pl.throws,
    pitches.teams,
    pitches.games,
    coalesce(t.pa, 0)                                                as batters_faced,
    pitches.outs_recorded,
    round(pitches.outs_recorded / 3.0, 2)                             as ip,
    {{ ip_display('pitches.outs_recorded') }}                         as ip_display,
    pitches.pitch_records,
    pitches.pitches_thrown,
    coalesce(t.so, 0) as so, coalesce(t.bb, 0) as bb, coalesce(t.ibb, 0) as ibb,
    coalesce(t.hbp, 0) as hbp, coalesce(t.hr, 0) as hr, coalesce(t.h, 0) as h,
    {{ divide('t.so', 't.pa') }}                                    as k_pct,
    {{ divide('t.bb', 't.pa') }}                                    as bb_pct,
    {{ divide('t.so - t.bb', 't.pa') }}                            as k_minus_bb_pct,
    {{ fip('t.hr', 't.bb', 't.hbp', 't.so', 'pitches.outs_recorded', 'league.fip_constant') }} as fip,
    {{ divide('t.woba_numerator', 't.woba_denominator') }}          as woba_allowed,
    {{ divide('t.xwoba_numerator', 't.woba_denominator') }}         as xwoba_allowed,
    coalesce(batted.bbe, 0)                                           as bbe_allowed,
    batted.avg_exit_velo                                              as avg_exit_velo_allowed,
    batted.hard_hit_pct                                               as hard_hit_pct_allowed,
    batted.barrel_pct                                                 as barrel_pct_allowed,
    pitches.outs_recorded >= {{ var('qualified_ip') }} * 3            as is_qualified
from pitches
join {{ ref('stg_players') }} pl on pl.player_id = pitches.pitcher_id
left join pa_totals t using (pitcher_id)
left join batted using (pitcher_id)
cross join league
