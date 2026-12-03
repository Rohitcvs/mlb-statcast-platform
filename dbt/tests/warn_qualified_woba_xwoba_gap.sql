{{ config(severity='warn') }}
-- WARN: a qualified hitter whose wOBA and xwOBA differ by more than .080. Unusual but possible
-- (an elite runner beating out grounders, or an extreme luck season); worth a look, not a failure.
select player_id, player_name, pa, woba, xwoba, woba_minus_xwoba
from {{ ref('mart_hitter_season') }}
where is_qualified and abs(woba_minus_xwoba) > 0.080
