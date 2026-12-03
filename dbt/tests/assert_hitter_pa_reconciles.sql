-- ERROR: every hitter's PA in the mart equals the number of their rows in int_plate_appearances,
-- and the totals match. Returns one row per mismatch (a passing test returns nothing).
with expected as (
    select batter_id as player_id, count(*) as pa
    from {{ ref('int_plate_appearances') }}
    group by batter_id
)

select coalesce(e.player_id, m.player_id) as player_id, e.pa as expected_pa, m.pa as mart_pa
from expected e
full outer join {{ ref('mart_hitter_season') }} m using (player_id)
where e.pa is distinct from m.pa

union all

select null, (select count(*) from {{ ref('int_plate_appearances') }}), (select sum(pa) from {{ ref('mart_hitter_season') }})
where (select count(*) from {{ ref('int_plate_appearances') }}) <> (select sum(pa) from {{ ref('mart_hitter_season') }})
