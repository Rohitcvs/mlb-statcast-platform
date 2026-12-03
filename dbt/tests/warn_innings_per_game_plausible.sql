{{ config(severity='warn') }}
-- WARN: both teams together pitch about 17.7-17.9 innings per game. Far outside 17-18.5 means the
-- outs_recorded logic in int_pitches is miscounting (e.g. double plays or the final half-inning).
select season, games, ip, ip_per_game from {{ ref('mart_league_season') }} where ip_per_game not between 17 and 18.5
