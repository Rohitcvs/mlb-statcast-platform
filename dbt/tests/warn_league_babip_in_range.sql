{{ config(severity='warn') }}
-- WARN: league BABIP has sat near .290-.300 for decades; outside .270-.320 suggests a definition problem.
select season, babip from {{ ref('mart_league_season') }} where babip not between 0.270 and 0.320
