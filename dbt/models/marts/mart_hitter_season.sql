with pa_totals as (

    select
        batter_id,
        string_agg(distinct batting_team, '/' order by batting_team) as teams,
        count(distinct game_pk)                                      as games,
        {{ pa_counting_stats() }}
    from {{ ref('int_plate_appearances') }}
    group by batter_id

),

batted as (

    select batter_id, {{ batted_ball_stats() }}
    from {{ ref('int_batted_balls') }}
    group by batter_id

)

select
    {{ var('season') }}                                  as season,
    t.batter_id                                         as player_id,
    pl.player_name,
    pl.bats,
    t.teams,
    t.games,
    t.pa, t.ab, t.h, t.singles, t.doubles, t.triples, t.hr, t.bb, t.ibb, t.hbp, t.so, t.sf, t.sh, t.tb,
    {{ pa_rate_stats() }},
    {{ divide('t.woba_numerator', 't.woba_denominator') }}
        - {{ divide('t.xwoba_numerator', 't.woba_denominator') }} as woba_minus_xwoba,
    coalesce(batted.bbe, 0)                              as bbe,
    batted.avg_exit_velo,
    batted.hard_hit_pct,
    batted.barrel_pct,
    t.woba_numerator,
    t.xwoba_numerator,
    t.woba_denominator,
    t.pa >= {{ var('qualified_pa') }}                   as is_qualified
from pa_totals t
join {{ ref('stg_players') }} pl on pl.player_id = t.batter_id
left join batted using (batter_id)
