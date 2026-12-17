-- ERROR: per-game pitch counts add up to the season arsenal for every pitcher and pitch type.
select a.arsenal_id, a.pitches as season_pitches, coalesce(g.pitches, 0) as game_pitches
from {{ ref('mart_pitch_arsenal') }} a
left join (
    select player_id, pitch_type, sum(pitches) as pitches
    from {{ ref('mart_pitcher_game_velocity') }}
    group by 1, 2
) g using (player_id, pitch_type)
where coalesce(g.pitches, 0) <> a.pitches
