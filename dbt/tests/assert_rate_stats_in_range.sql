-- ERROR: rate stats are fractions, so they must lie in [0, 1].
-- wOBA, xwOBA, SLG and ISO are weighted averages that can legitimately exceed 1 for tiny samples
-- (one PA, one home run: wOBA 2.0, SLG 4.0, ISO 3.0), so they are bounded by [0, 1] only from 50 PA up.
{% set bounded = {
    'mart_hitter_season': ['avg', 'obp', 'babip', 'k_pct', 'bb_pct', 'hard_hit_pct', 'barrel_pct'],
    'mart_pitcher_season': ['k_pct', 'bb_pct', 'woba_allowed', 'xwoba_allowed', 'hard_hit_pct_allowed', 'barrel_pct_allowed'],
    'mart_pitch_arsenal': ['usage_pct', 'whiff_pct', 'csw_pct'],
    'mart_team_season': ['avg', 'obp', 'slg', 'babip', 'k_pct', 'bb_pct', 'woba', 'xwoba', 'p_k_pct', 'p_bb_pct'],
    'mart_league_season': ['avg', 'obp', 'slg', 'babip', 'k_pct', 'bb_pct', 'woba', 'xwoba', 'hard_hit_pct', 'barrel_pct'],
} %}

{% for model, columns in bounded.items() %}
    {% for column in columns %}
select '{{ model }}' as model, '{{ column }}' as stat, {{ column }}::numeric as value
from {{ ref(model) }}
where ({{ column }} < 0 or {{ column }} > 1)
{% if model == 'mart_pitcher_season' and column in ('woba_allowed', 'xwoba_allowed') %}  and batters_faced >= 50{% endif %}
union all
    {% endfor %}
{% endfor %}

select 'mart_hitter_season', stat, value
from {{ ref('mart_hitter_season') }}
cross join lateral (values ('woba', woba), ('xwoba', xwoba), ('slg', slg), ('iso', iso)) v(stat, value)
where pa >= 50 and (value < 0 or value > 1)
