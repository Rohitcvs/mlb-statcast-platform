import pandas as pd
import pytest

from transform.build_silver import build_silver, enforce_types


def test_types_are_enforced(raw):
    typed, reasons = enforce_types(raw({"release_speed": "95.1", "balls": "2", "events": ""}))
    assert str(typed["game_pk"].dtype) == "Int64"
    assert str(typed["release_speed"].dtype) == "Float64"
    assert typed.loc[0, "release_speed"] == 95.1
    assert typed.loc[0, "balls"] == 2
    assert str(typed["game_date"].dtype).startswith("date32")
    assert pd.isna(typed.loc[0, "events"])  # empty CSV cell -> NULL, not ""
    assert reasons.tolist() == [""]


def test_unparseable_values_are_quarantined_not_silently_nulled(raw):
    valid, quarantine, _ = build_silver(raw({"release_speed": "fast"}, {"balls": "1.5", "at_bat_number": "2"}))
    assert valid.empty
    assert quarantine["reason"].tolist() == ["unparseable release_speed", "unparseable balls"]


def test_dedupe_on_natural_key_keeps_last_row(raw):
    valid, quarantine, duplicates = build_silver(
        raw({"release_speed": "90.0"}, {"release_speed": "91.0"}, {"pitch_number": "2"})
    )
    assert duplicates == 1
    assert len(valid) == 2 and quarantine.empty
    assert valid.loc[valid["pitch_number"] == 1, "release_speed"].item() == 91.0  # the corrected (later) row


@pytest.mark.parametrize(
    "override, reason",
    [
        ({"release_speed": "39.9"}, "release_speed outside 40-110 mph"),
        ({"release_speed": "110.1"}, "release_speed outside 40-110 mph"),
        ({"release_spin_rate": "-1"}, "release_spin_rate outside 0-4000 rpm"),
        ({"release_spin_rate": "4000.5"}, "release_spin_rate outside 0-4000 rpm"),
        ({"balls": "4"}, "balls outside 0-3"),
        ({"strikes": "3"}, "strikes outside 0-2"),
        ({"strikes": "-1"}, "strikes outside 0-2"),
        ({"game_pk": ""}, "missing game_pk"),
        ({"pitcher": ""}, "missing pitcher"),
        ({"batter": ""}, "missing batter"),
        ({"game_date": ""}, "missing game_date"),
        ({"type": "B", "description": "ball", "launch_speed": "88.0"}, "launch_speed on a pitch without bat contact"),
        (
            {"type": "S", "description": "swinging_strike", "launch_speed": "70.2"},
            "launch_speed on a pitch without bat contact",
        ),
    ],
)
def test_each_quarantine_rule(raw, override, reason):
    valid, quarantine, _ = build_silver(raw(override))
    assert valid.empty
    assert quarantine["reason"].tolist() == [reason]


@pytest.mark.parametrize(
    "override",
    [
        {"release_speed": "40", "release_spin_rate": "0", "balls": "3", "strikes": "2"},  # boundaries are inclusive
        {"release_speed": "110", "release_spin_rate": "4000"},
        {"release_speed": "", "release_spin_rate": ""},  # untracked pitch: NULL is allowed
        {"type": "X", "description": "hit_into_play", "bb_type": "line_drive", "launch_speed": "104.3"},
        {"type": "S", "description": "foul", "launch_speed": "81.7"},  # fouls are contact; Statcast measures them
    ],
)
def test_valid_rows_pass(raw, override):
    valid, quarantine, _ = build_silver(raw(override))
    assert len(valid) == 1 and quarantine.empty


def test_a_row_breaking_several_rules_lists_every_reason(raw):
    _, quarantine, _ = build_silver(raw({"balls": "5", "strikes": "4", "release_speed": "120"}))
    assert quarantine["reason"].item() == "release_speed outside 40-110 mph; balls outside 0-3; strikes outside 0-2"


def test_valid_and_quarantined_rows_are_split(raw):
    valid, quarantine, _ = build_silver(raw({}, {"pitch_number": "2", "balls": "4"}, {"pitch_number": "3"}))
    assert valid["pitch_number"].tolist() == [1, 3]
    assert quarantine["pitch_number"].tolist() == [2]


def test_missing_curated_column_fails_loudly(raw):
    with pytest.raises(ValueError, match="launch_speed"):
        build_silver(raw({}).drop(columns=["launch_speed"]))
