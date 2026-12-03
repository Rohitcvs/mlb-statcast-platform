{{ config(severity='warn') }}
-- WARN: league wOBA is usually .300-.330; outside .290-.340 suggests a weighting or filtering problem.
select season, woba from {{ ref('mart_league_season') }} where woba not between 0.290 and 0.340
