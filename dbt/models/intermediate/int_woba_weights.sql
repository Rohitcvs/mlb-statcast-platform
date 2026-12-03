{#
    The season's wOBA weight for each plate-appearance event, read from the data rather than hardcoded.
    Savant puts the weight on every PA in woba_value (e.g. single 0.9, home run 2.0 in 2026); the most common
    value per event is that weight. Used to fill the ~0.1% of PAs whose woba_value is missing in the export.
#}
select
    event,
    mode() within group (order by woba_value) as woba_weight,
    count(*)                                  as plate_appearances
from {{ ref('stg_pitches') }}
where event is not null
  and woba_denom = 1
  and woba_value is not null
group by event
