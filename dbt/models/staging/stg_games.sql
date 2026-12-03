select
    game_pk,
    game_date,
    home_team,
    away_team,
    venue
from {{ source('gold', 'dim_game') }}
where extract(year from game_date) = {{ var('season') }}
