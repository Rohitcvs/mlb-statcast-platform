{#
    League-wide totals for the season (one row). Supplies the FIP constant and the league baselines that the
    warn-severity tests check (league wOBA, BABIP).
#}
with pa_totals as (
    select {{ pa_counting_stats() }}
    from {{ ref('int_plate_appearances') }}
),

pitches as (
    select
        count(distinct game_pk)                    as games,
        count(*)                                   as pitch_records,
        count(*) filter (where is_thrown_pitch)    as pitches_thrown,
        sum(outs_recorded)                         as outs_recorded,
        sum(runs_scored)                           as runs
    from {{ ref('int_pitches') }}
),

batted as (
    select {{ batted_ball_stats() }}
    from {{ ref('int_batted_balls') }}
)

select
    {{ var('season') }}                                         as season,
    pitches.games,
    pitches.pitch_records,
    pitches.pitches_thrown,
    t.*,
    {{ pa_rate_stats() }},
    batted.*,
    pitches.outs_recorded,
    round(pitches.outs_recorded / 3.0, 1)                       as ip,
    round(pitches.outs_recorded / 3.0 / nullif(pitches.games, 0), 2) as ip_per_game,
    pitches.runs,
    -- RA9: all runs (earned or not) per 9 innings. Statcast has no earned-run flag, so this replaces ERA.
    round(9 * pitches.runs / nullif(pitches.outs_recorded / 3.0, 0), 3) as ra9,
    -- FIP constant: chosen so that league FIP equals league RA9.
    round(9 * pitches.runs / nullif(pitches.outs_recorded / 3.0, 0)
          - (13 * t.hr + 3 * (t.bb + t.hbp) - 2 * t.so) / nullif(pitches.outs_recorded / 3.0, 0), 3)
                                                                as fip_constant
from pa_totals t
cross join pitches
cross join batted
