{#
    Stat formulas, defined once and reused by the hitter, pitcher, team and league marts.
    Rates are stored as fractions (0.254, not 25.4%) and rounded to 3 decimals, the way baseball prints them.
#}

{% macro divide(numerator, denominator, scale=3) -%}
    round(({{ numerator }})::numeric / nullif({{ denominator }}, 0), {{ scale }})
{%- endmacro %}


{# Counting stats aggregated from int_plate_appearances rows. `p` prefixes every output column. #}
{% macro pa_counting_stats(p='') -%}
    count(*)                                         as {{ p }}pa,
    count(*) filter (where is_at_bat)                as {{ p }}ab,
    count(*) filter (where is_hit)                   as {{ p }}h,
    count(*) filter (where event = 'single')         as {{ p }}singles,
    count(*) filter (where event = 'double')         as {{ p }}doubles,
    count(*) filter (where event = 'triple')         as {{ p }}triples,
    count(*) filter (where event = 'home_run')       as {{ p }}hr,
    count(*) filter (where is_walk)                  as {{ p }}bb,
    count(*) filter (where event = 'intent_walk')    as {{ p }}ibb,
    count(*) filter (where event = 'hit_by_pitch')   as {{ p }}hbp,
    count(*) filter (where is_strikeout)             as {{ p }}so,
    count(*) filter (where is_sac_fly)               as {{ p }}sf,
    count(*) filter (where is_sac_bunt)              as {{ p }}sh,
    coalesce(sum(total_bases), 0)                    as {{ p }}tb,
    -- Summed as numeric: woba values are float4, and a float4 sum keeps ~7 digits, so a season total (~57,000)
    -- drifted by ~0.5 with row order. numeric sums of the exact 0.9 / 1.25 / ... weights are exact and repeatable.
    sum(woba_numerator::numeric)                     as {{ p }}woba_numerator,
    sum(xwoba_numerator::numeric)                    as {{ p }}xwoba_numerator,
    sum(woba_denom)                                  as {{ p }}woba_denominator
{%- endmacro %}


{# Rate stats computed from the columns produced by pa_counting_stats(p). #}
{% macro pa_rate_stats(p='') -%}
    {{ divide(p ~ 'h', p ~ 'ab') }}                                                       as {{ p }}avg,
    {{ divide(p ~ 'h + ' ~ p ~ 'bb + ' ~ p ~ 'hbp', p ~ 'ab + ' ~ p ~ 'bb + ' ~ p ~ 'hbp + ' ~ p ~ 'sf') }} as {{ p }}obp,
    {{ divide(p ~ 'tb', p ~ 'ab') }}                                                      as {{ p }}slg,
    round(
        ({{ p }}h + {{ p }}bb + {{ p }}hbp)::numeric / nullif({{ p }}ab + {{ p }}bb + {{ p }}hbp + {{ p }}sf, 0)
        + {{ p }}tb::numeric / nullif({{ p }}ab, 0), 3)                                    as {{ p }}ops,
    {{ divide(p ~ 'tb - ' ~ p ~ 'h', p ~ 'ab') }}                                         as {{ p }}iso,
    {{ divide(p ~ 'h - ' ~ p ~ 'hr', p ~ 'ab - ' ~ p ~ 'so - ' ~ p ~ 'hr + ' ~ p ~ 'sf') }} as {{ p }}babip,
    {{ divide(p ~ 'so', p ~ 'pa') }}                                                      as {{ p }}k_pct,
    {{ divide(p ~ 'bb', p ~ 'pa') }}                                                      as {{ p }}bb_pct,
    {{ divide(p ~ 'woba_numerator', p ~ 'woba_denominator') }}                            as {{ p }}woba,
    {{ divide(p ~ 'xwoba_numerator', p ~ 'woba_denominator') }}                           as {{ p }}xwoba
{%- endmacro %}


{# Batted-ball quality aggregated from int_batted_balls rows; denominators are tracked batted-ball events. #}
{% macro batted_ball_stats(p='') -%}
    count(*) filter (where is_tracked)                                                as {{ p }}bbe,
    round(avg(launch_speed)::numeric, 1)                                              as {{ p }}avg_exit_velo,
    {{ divide('count(*) filter (where is_hard_hit)', 'count(*) filter (where is_tracked)') }} as {{ p }}hard_hit_pct,
    {{ divide('count(*) filter (where is_barrel)', 'count(*) filter (where is_tracked)') }}   as {{ p }}barrel_pct
{%- endmacro %}


{#
    FIP = (13*HR + 3*(BB + HBP) - 2*K) / IP + constant.
    The constant puts FIP on the same scale as a runs-per-9 stat (see mart_league_season.fip_constant).
#}
{% macro fip(hr, bb, hbp, so, outs, constant) -%}
    round(((13 * {{ hr }} + 3 * ({{ bb }} + {{ hbp }}) - 2 * {{ so }})::numeric / nullif({{ outs }} / 3.0, 0))
          + {{ constant }}, 2)
{%- endmacro %}


{# Innings pitched in baseball notation: 20 outs -> '6.2' (6 innings and 2 outs), not 6.67. #}
{% macro ip_display(outs) -%}
    ({{ outs }} / 3)::text || '.' || ({{ outs }} % 3)::text
{%- endmacro %}
