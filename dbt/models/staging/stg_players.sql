select
    player_id,
    full_name        as player_name,
    throws,
    bats,
    primary_position
from {{ source('gold', 'dim_player') }}
