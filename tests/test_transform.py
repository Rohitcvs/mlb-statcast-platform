from collections import Counter

import pandas as pd
import pytest

from pipeline.transform.build_silver import build_silver, enforce_types, summary
from pipeline.transform.quality_rules import (
    CONTACT_DESCRIPTIONS,
    ERROR,
    NO_CONTACT_DESCRIPTIONS,
    RULES,
    WARN,
    violations,
)

# ---------------------------------------------------------------- typing and dedupe


def test_types_are_enforced(raw):
    typed, failures = enforce_types(raw({"release_speed": "95.1", "balls": "2", "events": ""}))
    assert str(typed["game_pk"].dtype) == "Int64"
    assert str(typed["release_speed"].dtype) == "Float64"
    assert typed.loc[0, "release_speed"] == 95.1
    assert typed.loc[0, "balls"] == 2
    assert str(typed["game_date"].dtype).startswith("date32")
    assert pd.isna(typed.loc[0, "events"])  # empty CSV cell -> NULL, not ""
    assert not any(mask.any() for mask in failures.values())


def test_unparseable_values_are_quarantined_not_silently_nulled(raw):
    day = build_silver(raw({"release_speed": "fast"}, {"balls": "1.5", "at_bat_number": "2"}))
    assert day.valid.empty
    assert day.quarantine["reason"].tolist() == ["unparseable_value(release_speed)", "unparseable_value(balls)"]
    assert day.errors == {"unparseable_value": 2}


def test_dedupe_on_natural_key_keeps_last_row(raw):
    day = build_silver(raw({"release_speed": "90.0"}, {"release_speed": "91.0"}, {"pitch_number": "2"}))
    assert day.duplicates == 1
    assert len(day.valid) == 2 and day.quarantine.empty
    assert day.valid.loc[day.valid["pitch_number"] == 1, "release_speed"].item() == 91.0  # the later row


# ---------------------------------------------------------------- ERROR rules: quarantine


@pytest.mark.parametrize(
    "override, reason",
    [
        ({"release_speed": "24.9"}, "release_speed_out_of_range"),
        ({"release_speed": "110.1"}, "release_speed_out_of_range"),
        ({"release_spin_rate": "-1"}, "spin_rate_out_of_range"),
        ({"release_spin_rate": "4000.5"}, "spin_rate_out_of_range"),
        ({"balls": "4"}, "balls_out_of_range"),
        ({"balls": "-1"}, "balls_out_of_range"),
        ({"strikes": "3"}, "strikes_out_of_range"),
        ({"game_pk": ""}, "missing_natural_key(game_pk)"),
        ({"at_bat_number": ""}, "missing_natural_key(at_bat_number)"),
        ({"pitch_number": ""}, "missing_natural_key(pitch_number)"),
        ({"pitcher": ""}, "missing_required_field(pitcher)"),
        ({"batter": ""}, "missing_required_field(batter)"),
        ({"game_date": ""}, "missing_required_field(game_date)"),
        ({"type": "B", "description": "ball", "launch_speed": "88.0"}, "launch_speed_without_contact"),
    ],
)
def test_each_error_rule_quarantines(raw, override, reason):
    day = build_silver(raw(override))
    assert day.valid.empty
    assert day.quarantine["reason"].tolist() == [reason]


def test_a_row_breaking_several_error_rules_lists_every_reason(raw):
    day = build_silver(raw({"balls": "5", "strikes": "4", "release_speed": "120"}))
    assert day.quarantine["reason"].item() == "release_speed_out_of_range; balls_out_of_range; strikes_out_of_range"
    assert day.errors == {"release_speed_out_of_range": 1, "balls_out_of_range": 1, "strikes_out_of_range": 1}


# ---------------------------------------------------------------- WARN rules: keep and flag


@pytest.mark.parametrize(
    "override, flags",
    [
        ({"release_speed": "33.4", "pitch_type": "EP"}, ["slow_pitch"]),  # position player's eephus: kept
        ({"release_speed": "25"}, ["slow_pitch"]),  # lowest valid speed
        ({"release_speed": "49.9"}, ["slow_pitch"]),
        ({"release_speed": "50"}, []),  # bounds are inclusive
        ({"release_spin_rate": "499"}, ["unusual_spin"]),
        ({"release_spin_rate": "3500.1"}, ["unusual_spin"]),
        ({"release_spin_rate": "500"}, []),
        ({"release_spin_rate": "3500"}, []),
        ({"release_speed": "38.0", "release_spin_rate": "300"}, ["slow_pitch", "unusual_spin"]),
        ({"description": "brand_new_value", "type": "S"}, ["unknown_description"]),
        ({"release_speed": "", "release_spin_rate": ""}, []),  # untracked pitch: NULL is neither error nor warning
    ],
)
def test_warn_rules_keep_the_row_and_flag_it(raw, override, flags):
    day = build_silver(raw(override))
    assert day.quarantine.empty
    assert day.valid["qc_flags"].tolist() == [flags]


def test_quarantined_rows_also_carry_their_warnings(raw):
    day = build_silver(raw({"release_speed": "30", "balls": "4"}))
    assert day.quarantine["reason"].item() == "balls_out_of_range"
    assert day.quarantine["qc_flags"].item() == ["slow_pitch"]
    assert day.warnings == {}  # warnings are counted on kept rows only


def test_counts_by_rule_and_run_summary(raw):
    day = build_silver(raw({}, {"pitch_number": "2", "release_speed": "35"}, {"pitch_number": "3", "strikes": "3"}))
    assert day.errors == {"strikes_out_of_range": 1}
    assert day.warnings == {"slow_pitch": 1}

    text = summary(Counter(dates=1, valid=2, quarantined=1), day.errors, day.warnings)
    assert "ERROR    strikes_out_of_range" in text and "WARN     slow_pitch" in text
    assert "spin_rate_out_of_range" in text  # every configured rule is listed, zero counts too


# ---------------------------------------------------------------- the bat-contact rule


@pytest.mark.parametrize("description", sorted(CONTACT_DESCRIPTIONS))
def test_exit_velocity_is_valid_on_every_contact_description(raw, description):
    day = build_silver(raw({"type": "S", "description": description, "launch_speed": "81.7"}))
    assert len(day.valid) == 1 and day.valid["qc_flags"].item() == []


@pytest.mark.parametrize("description", sorted(NO_CONTACT_DESCRIPTIONS))
def test_exit_velocity_without_contact_is_quarantined(raw, description):
    day = build_silver(raw({"type": "B", "description": description, "launch_speed": "81.7"}))
    assert day.quarantine["reason"].tolist() == ["launch_speed_without_contact"]


@pytest.mark.parametrize("description", sorted(NO_CONTACT_DESCRIPTIONS | CONTACT_DESCRIPTIONS))
def test_every_known_description_without_exit_velocity_is_clean(raw, description):
    day = build_silver(raw({"description": description, "launch_speed": ""}))
    assert len(day.valid) == 1 and day.valid["qc_flags"].item() == []


def test_catcher_interference_hit_into_play_with_type_s_counts_as_contact(raw):
    # 9 pitches in 2026 are type S + hit_into_play with exit velocity; contact is decided by description, not type.
    day = build_silver(raw({"type": "S", "description": "hit_into_play", "launch_speed": "95.0"}))
    assert len(day.valid) == 1


def test_unknown_description_with_exit_velocity_is_quarantined_and_flagged(raw):
    day = build_silver(raw({"description": "brand_new_value", "launch_speed": "90"}))
    assert day.quarantine["reason"].item() == "launch_speed_without_contact"
    assert day.quarantine["qc_flags"].item() == ["unknown_description"]


def test_contact_vocabularies_do_not_overlap():
    assert not CONTACT_DESCRIPTIONS & NO_CONTACT_DESCRIPTIONS


# ---------------------------------------------------------------- the rules config itself


def test_every_rule_has_a_valid_severity_and_kind():
    kinds = {"parse", "required", "outside", "contact", "vocab"}
    for name, rule in RULES.items():
        assert rule["severity"] in (ERROR, WARN), name
        assert rule["kind"] in kinds, name


def test_warn_ranges_sit_inside_error_ranges():
    # Otherwise a value could be flagged as unusual AND quarantined as impossible by the same measurement.
    assert RULES["release_speed_out_of_range"]["min"] < RULES["slow_pitch"]["min"]
    spin_error, spin_warn = RULES["spin_rate_out_of_range"], RULES["unusual_spin"]
    assert spin_error["min"] < spin_warn["min"] < spin_warn["max"] < spin_error["max"]


def test_violations_cover_every_non_parse_rule(raw):
    typed, _ = enforce_types(raw({}))
    names = {name.split("(")[0] for name in violations(typed)}
    assert names == {name for name, rule in RULES.items() if rule["kind"] != "parse"}


def test_missing_curated_column_fails_loudly(raw):
    with pytest.raises(ValueError, match="launch_speed"):
        build_silver(raw({}).drop(columns=["launch_speed"]))


# ---------------------------------------------------------------- the data contract inside transform


def _bronze_csv(frame: pd.DataFrame) -> bytes:
    from pipeline.quality.contract import load_contract

    for column in sorted(load_contract().unused):
        frame[column] = ""
    return frame.to_csv(index=False).encode()


def test_a_day_that_breaks_the_contract_writes_nothing(raw, s3):
    from datetime import date

    from pipeline.common import storage
    from pipeline.transform.build_silver import process_day

    day = date(2026, 4, 1)
    bronze = raw({}).rename(columns={"balls": "ball_count"})
    s3.put_object("bronze", storage.partition_key("statcast", day, "statcast.csv"), _bronze_csv(bronze))
    outcome = process_day(s3, day, run_id="run-1")
    assert outcome.silver is None and outcome.report.blocked
    # No Silver data for the day, so load can't pick it up; only the isolation record with its reason.
    assert [k for (bucket, k) in s3.objects if bucket == "silver"] == [
        "_quarantine/game_date=2026-04-01/contract_violation.json"
    ]
    violation = s3.json("silver", "_quarantine/game_date=2026-04-01/contract_violation.json")
    assert violation["reason"] == "schema_drift.missing_required: balls"  # too different to suggest a rename
    assert violation["run_id"] == "run-1"
    assert any(r.check_name == "schema_drift.missing_required" and r.status == "fail" for r in outcome.results)

    # Once the file is fixed, the day builds and the isolation record is removed.
    s3.put_object("bronze", storage.partition_key("statcast", day, "statcast.csv"), _bronze_csv(raw({})))
    assert process_day(s3, day).silver is not None
    assert ("silver", "_quarantine/game_date=2026-04-01/contract_violation.json") not in s3.objects


def test_a_day_with_a_new_column_is_built_and_reports_the_warning(raw, s3):
    from datetime import date

    from pipeline.common import storage
    from pipeline.transform.build_silver import process_day

    day = date(2026, 4, 1)
    bronze = raw({})
    bronze["pitch_tempo"] = "17.2"
    s3.put_object("bronze", storage.partition_key("statcast", day, "statcast.csv"), _bronze_csv(bronze))
    outcome = process_day(s3, day)
    assert outcome.silver is not None and len(outcome.silver.valid) == 1
    statuses = {r.check_name: r.status for r in outcome.results}
    assert statuses["schema_drift.new_column"] == "warn"
    assert statuses["row_rules.quarantine"] == "pass"
