"""Data-quality rules for Silver: every threshold and severity lives here, in one place.

Two severities:
    ERROR -> the row is impossible or unusable: it goes to s3://silver/_quarantine/ and never reaches Gold.
    WARN  -> the row is plausible but unusual: it is KEPT, and the rule name is added to its `qc_flags`
             so analysts can filter it (e.g. WHERE NOT 'slow_pitch' = ANY(qc_flags)).

The split matters because real baseball has outliers. A position player lobbing a 33 mph eephus in a
blowout is a real pitch: quarantining it would leave holes in at-bats and undercount team pitch totals.
A 140 mph pitch is a tracking error. ERROR bounds are "physically impossible"; WARN bounds are "rare".

Rule kinds:
    parse     value present in the CSV but not parseable as the column's type (checked while typing)
    required  any of `columns` is NULL
    outside   `column` is non-NULL and below `min` or above `max` (either bound may be None; bounds inclusive)
    contact   launch_speed recorded on a pitch whose description is not bat-on-ball contact
    vocab     description is not in any known vocabulary (a new Statcast value worth looking at)
"""

import pandas as pd

ERROR = "error"
WARN = "warn"

# --- Pitch-result vocabulary --------------------------------------------------------------------------------------
# The Savant CSV docs (https://baseballsavant.mlb.com/csv-docs) define `type` (B = ball, S = strike, X = in play)
# but do not enumerate `description`. These sets are every description value in the 2026 regular season
# (716,792 pitches, all 16 observed values classified), plus values used in earlier seasons, marked below.

# Bat touched the ball. Statcast tracks exit velocity on most of these: in 2026, 112,883 of 129,101 fouls had
# a launch_speed, so contact is NOT the same as type = X (ball in play).
CONTACT_DESCRIPTIONS = frozenset(
    {
        "hit_into_play",  # ball in play (type X; also type S on catcher interference, 9 pitches in 2026)
        "foul",  # type S, usually with exit velocity
        "foul_tip",  # caught foul tip, counts as a strike; tracked contact but no exit velocity in 2026
        "foul_bunt",
        "bunt_foul_tip",
        "foul_pitchout",  # earlier seasons
        "hit_into_play_no_out",  # earlier seasons (before hit_into_play was unified)
        "hit_into_play_score",  # earlier seasons
    }
)

# Bat did not touch the ball: an exit velocity here is a tracking/attribution error.
NO_CONTACT_DESCRIPTIONS = frozenset(
    {
        "ball",
        "blocked_ball",  # ball in the dirt, blocked by the catcher
        "automatic_ball",  # pitch-clock or other rule violation by the pitcher
        "hit_by_pitch",
        "pitchout",
        "called_strike",
        "swinging_strike",
        "swinging_strike_blocked",
        "missed_bunt",
        "automatic_strike",  # pitch-clock violation by the batter
        "swinging_pitchout",
        "intent_ball",  # earlier seasons (pitched intentional walks)
    }
)

# --- Rules ---------------------------------------------------------------------------------------------------------
NATURAL_KEY = ["game_pk", "at_bat_number", "pitch_number"]

RULES: dict[str, dict] = {
    # ERROR: quarantine ----------------------------------------------------------------------------------------------
    # A value that doesn't parse ("fast" in release_speed) is quarantined, never silently turned into NULL.
    "unparseable_value": {"severity": ERROR, "kind": "parse"},
    # Without the natural key a pitch can't be deduplicated or upserted.
    "missing_natural_key": {"severity": ERROR, "kind": "required", "columns": NATURAL_KEY},
    # Gold needs these: game_date partitions the data; pitcher/batter/teams are NOT NULL foreign-key columns.
    "missing_required_field": {
        "severity": ERROR,
        "kind": "required",
        "columns": ["game_date", "pitcher", "batter", "home_team", "away_team"],
    },
    # Slowest real pitches are ~30 mph position-player lobs; the fastest ever tracked is ~105.8 mph.
    # Outside 25-110 is a tracking error, not a pitch.
    "release_speed_out_of_range": {
        "severity": ERROR,
        "kind": "outside",
        "column": "release_speed",
        "min": 25,
        "max": 110,
    },
    # Spin rate is a magnitude in rpm: negative is impossible, and nothing thrown by a human reaches 4,000.
    "spin_rate_out_of_range": {
        "severity": ERROR,
        "kind": "outside",
        "column": "release_spin_rate",
        "min": 0,
        "max": 4000,
    },
    # Counts are recorded BEFORE the pitch, so 4 balls or 3 strikes can't exist (the plate appearance would be over).
    "balls_out_of_range": {"severity": ERROR, "kind": "outside", "column": "balls", "min": 0, "max": 3},
    "strikes_out_of_range": {"severity": ERROR, "kind": "outside", "column": "strikes", "min": 0, "max": 2},
    # Exit velocity measures the ball coming off the bat; without contact there is nothing to measure.
    "launch_speed_without_contact": {"severity": ERROR, "kind": "contact"},
    # WARN: keep and flag --------------------------------------------------------------------------------------------
    # Under 50 mph is almost always a position player pitching or an eephus: real, but it skews velocity averages.
    "slow_pitch": {"severity": WARN, "kind": "outside", "column": "release_speed", "min": 50, "max": None},
    # Typical MLB spin is roughly 1,500-3,000 rpm. Under 500 (knuckleballs, lobs, partial tracking) or over 3,500
    # (only elite breaking balls) is rare enough to double-check before using in spin analysis.
    "unusual_spin": {"severity": WARN, "kind": "outside", "column": "release_spin_rate", "min": 500, "max": 3500},
    # A description outside both vocabularies above means Statcast added or renamed a value: update the sets.
    "unknown_description": {"severity": WARN, "kind": "vocab"},
}


def violations(df: pd.DataFrame) -> dict[str, pd.Series]:
    """Evaluate every rule except `parse` on a typed frame. Returns {rule name: boolean mask of violating rows}.

    `required` rules return a frame of per-column masks instead, so the reason can name the missing column.
    """
    masks: dict[str, pd.Series] = {}
    for name, rule in RULES.items():
        kind = rule["kind"]
        if kind == "parse":
            continue
        if kind == "required":
            for column in rule["columns"]:
                masks[f"{name}({column})"] = df[column].isna()
            continue
        if kind == "outside":
            value = df[rule["column"]]
            mask = pd.Series(False, index=df.index)
            if rule["min"] is not None:
                mask |= (value < rule["min"]).fillna(False)
            if rule["max"] is not None:
                mask |= (value > rule["max"]).fillna(False)
        elif kind == "contact":
            mask = df["launch_speed"].notna() & ~df["description"].isin(CONTACT_DESCRIPTIONS).fillna(False)
        elif kind == "vocab":
            known = CONTACT_DESCRIPTIONS | NO_CONTACT_DESCRIPTIONS
            mask = df["description"].notna() & ~df["description"].isin(known).fillna(False)
        else:
            raise ValueError(f"Unknown rule kind {kind!r} for rule {name}")
        masks[name] = mask.fillna(False).astype(bool)
    return masks


def rule_name(entry: str) -> str:
    """'missing_required_field(pitcher)' -> 'missing_required_field'."""
    return entry.split("(", 1)[0]


def severity(entry: str) -> str:
    return RULES[rule_name(entry)]["severity"]
