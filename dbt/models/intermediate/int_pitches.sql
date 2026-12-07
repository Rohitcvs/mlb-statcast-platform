{#
    One row per pitch record, enriched with what every mart needs:
      - batting / fielding team (the home team pitches in the top of the inning)
      - swing / whiff / called-strike flags from the pitch description
      - outs_recorded and runs_scored on this pitch, derived from the next pitch in the same half-inning
#}

{% set swing_descriptions = [
    'swinging_strike', 'swinging_strike_blocked', 'foul', 'foul_tip', 'hit_into_play',
    'foul_bunt', 'missed_bunt', 'bunt_foul_tip', 'swinging_pitchout', 'foul_pitchout'] %}
{#- Validated against Savant's 2026 pitch-arsenal whiff% (scripts/validation/compare_whiff_definitions.py): with bunt
    attempts as swings and foul tips as whiffs, 790 of 795 pitcher + pitch types (300+ thrown) match exactly. -#}
{% set whiff_descriptions = [
    'swinging_strike', 'swinging_strike_blocked', 'foul_tip', 'missed_bunt', 'bunt_foul_tip', 'swinging_pitchout'] %}

with pitches as (

    select p.*, g.home_team, g.away_team
    from {{ ref('stg_pitches') }} p
    join {{ ref('stg_games') }} g using (game_pk)

),

sequenced as (

    select
        *,
        inning * 2 + (inning_topbot = 'Bot')::int as half_inning_seq,
        lead(outs_when_up) over half_inning      as next_outs_when_up,
        lead(bat_score) over half_inning         as next_bat_score
    from pitches
    window half_inning as (partition by game_pk, inning, inning_topbot order by at_bat_number, pitch_number)

),

flagged as (

    select
        *,
        half_inning_seq = max(half_inning_seq) over (partition by game_pk) as is_final_half_inning
    from sequenced

)

select
    pitch_id,
    pa_id,
    game_pk,
    game_date,
    at_bat_number,
    pitch_number,
    pitcher_id,
    batter_id,
    case when inning_topbot = 'Top' then away_team else home_team end as batting_team,
    case when inning_topbot = 'Top' then home_team else away_team end as fielding_team,
    inning,
    inning_topbot,
    outs_when_up,
    balls,
    strikes,
    p_throws,
    stand,
    coalesce(pitch_type, 'UN')               as pitch_type,   -- UN = Statcast's "unknown"; untagged pitches join it
    pitch_name,
    release_speed,
    release_spin_rate,
    round((pfx_x * 12)::numeric, 1)          as horizontal_break_in,       -- feet -> inches
    round((pfx_z * 12)::numeric, 1)          as induced_vertical_break_in, -- movement vs. a spinless pitch
    plate_x,
    plate_z,
    zone,
    pitch_result_type,
    description,
    event,
    bb_type,
    launch_speed,
    launch_angle,
    launch_speed_angle,
    xwoba,
    woba_value,
    woba_denom,
    babip_value,
    iso_value,
    qc_flags,

    -- Automatic balls and strikes (Gold's is_automatic_pitch: intentional walks, pitch-clock violations) are
    -- records, not thrown pitches. Neither description is a swing or a called strike, so they are also outside
    -- the whiff% and CSW% numerators and denominators.
    not is_automatic_pitch                                                     as is_thrown_pitch,
    description in ('{{ swing_descriptions | join("', '") }}')                as is_swing,
    description in ('{{ whiff_descriptions | join("', '") }}')                as is_whiff,
    description = 'called_strike'                                              as is_called_strike,

    -- Outs made between this pitch and the next one: covers strikeouts, double plays AND baserunning outs
    -- (caught stealing, pickoffs) because outs_when_up is the pre-pitch count on every pitch.
    -- The last pitch of a half-inning ends it with 3 outs, except in the game's final half-inning
    -- (walk-off, or a rain-shortened game), where the outs come from the play itself.
    case
        when next_outs_when_up is not null then greatest(next_outs_when_up - outs_when_up, 0)
        when not is_final_half_inning or event = 'truncated_pa' then 3 - outs_when_up
        else least(3 - outs_when_up,
            case
                when event in ('field_out', 'force_out', 'sac_fly', 'sac_bunt', 'fielders_choice_out',
                               'strikeout', 'other_out') then 1
                when event in ('grounded_into_double_play', 'double_play', 'strikeout_double_play',
                               'sac_fly_double_play', 'sac_bunt_double_play') then 2
                when event = 'triple_play' then 3
                else 0
            end)
    end                                                                        as outs_recorded,

    -- Runs scored on this pitch, and between it and the next pitch (e.g. a balk or a steal of home).
    -- Summed over a half-inning this telescopes to: final post_bat_score - first bat_score.
    case
        when next_bat_score is not null then greatest(next_bat_score - bat_score, 0)
        else greatest(post_bat_score - bat_score, 0)
    end                                                                        as runs_scored

from flagged
