{# One row per team: batting (as the batting team) and pitching (as the fielding team), same formulas as players. #}
with batting as (

    select batting_team as team, {{ pa_counting_stats() }}
    from {{ ref('int_plate_appearances') }}
    group by batting_team

),

pitching as (

    select fielding_team as team, {{ pa_counting_stats('p_') }}
    from {{ ref('int_plate_appearances') }}
    group by fielding_team

),

runs_scored as (

    select batting_team as team, count(distinct game_pk) as games, sum(runs_scored) as runs_scored
    from {{ ref('int_pitches') }}
    group by batting_team

),

defense as (

    select
        fielding_team                               as team,
        sum(runs_scored)                            as runs_allowed,
        sum(outs_recorded)                          as outs_recorded,
        count(*)                                    as pitch_records,
        count(*) filter (where is_thrown_pitch)     as pitches_thrown
    from {{ ref('int_pitches') }}
    group by fielding_team

),

league as (

    select fip_constant from {{ ref('mart_league_season') }}

)

select
    {{ var('season') }}                                         as season,
    b.team,
    r.games,
    -- batting
    b.pa, b.ab, b.h, b.doubles, b.triples, b.hr, b.bb, b.hbp, b.so,
    {{ pa_rate_stats() }},
    r.runs_scored,
    round(r.runs_scored::numeric / nullif(r.games, 0), 2)       as runs_per_game,
    -- pitching
    p.p_pa                                                      as batters_faced,
    d.outs_recorded,
    round(d.outs_recorded / 3.0, 1)                             as ip,
    p.p_so, p.p_bb, p.p_hbp, p.p_hr,
    {{ divide('p.p_so', 'p.p_pa') }}                            as p_k_pct,
    {{ divide('p.p_bb', 'p.p_pa') }}                            as p_bb_pct,
    {{ divide('p.p_woba_numerator', 'p.p_woba_denominator') }}  as p_woba_allowed,
    {{ divide('p.p_xwoba_numerator', 'p.p_woba_denominator') }} as p_xwoba_allowed,
    {{ fip('p.p_hr', 'p.p_bb', 'p.p_hbp', 'p.p_so', 'd.outs_recorded', 'league.fip_constant') }} as fip,
    d.runs_allowed,
    round(9 * d.runs_allowed / nullif(d.outs_recorded / 3.0, 0), 2) as ra9,
    r.runs_scored - d.runs_allowed                              as run_differential,
    d.pitch_records,
    d.pitches_thrown
from batting b
join pitching p using (team)
join runs_scored r using (team)
join defense d using (team)
cross join league
