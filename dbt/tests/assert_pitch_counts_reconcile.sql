-- ERROR: pitch counts in the marts add up exactly to gold.fact_pitch for the season.
with source as (
    select
        count(*)                                                                          as pitch_records,
        count(*) filter (where description not in ('automatic_ball', 'automatic_strike')) as pitches_thrown
    from {{ source('gold', 'fact_pitch') }}
    where extract(year from game_date) = {{ var('season') }}
),

checks as (
    select 'mart_pitcher_season.pitch_records' as check_name,
           (select sum(pitch_records) from {{ ref('mart_pitcher_season') }}) as mart_total, pitch_records as source_total
    from source
    union all
    select 'mart_pitcher_season.pitches_thrown',
           (select sum(pitches_thrown) from {{ ref('mart_pitcher_season') }}), pitches_thrown
    from source
    union all
    select 'mart_team_season.pitch_records',
           (select sum(pitch_records) from {{ ref('mart_team_season') }}), pitch_records
    from source
    union all
    select 'mart_pitch_arsenal.pitches',
           (select sum(pitches) from {{ ref('mart_pitch_arsenal') }}), pitches_thrown
    from source
    union all
    select 'mart_league_season.pitch_records',
           (select pitch_records from {{ ref('mart_league_season') }}), pitch_records
    from source
)

select * from checks where mart_total is distinct from source_total
