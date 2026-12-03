"""The Bronze data contract and each schema-drift class, on tiny hand-made files."""

import pandas as pd
import pytest

from pipeline.quality.contract import compatible, infer_type, load_contract, validate
from pipeline.quality.results import FAIL, PASS, WARNED
from pipeline.transform.build_silver import COLUMNS, build_silver
from tests.conftest import raw_rows

CONTRACT = load_contract()


def bronze(*overrides: dict) -> pd.DataFrame:
    """A file with the full 2026 header: the curated columns plus every known-unused column (empty)."""
    frame = raw_rows(*(overrides or ({},)))
    for column in sorted(CONTRACT.unused):
        frame[column] = ""
    return frame


def status(report, check_name):
    return next(r for r in report.results if r.check_name == check_name).status


def test_contract_matches_the_2026_export_and_silver():
    assert CONTRACT.version == "1.0.0"
    assert len(CONTRACT.columns) + len(CONTRACT.unused) == 119  # the measured 2026 header
    assert list(COLUMNS) == [c.name for c in CONTRACT.columns]  # Silver types come from the contract
    for column in ("game_pk", "at_bat_number", "pitch_number", "balls", "strikes", "type", "home_score"):
        assert CONTRACT.by_name[column].required


def test_a_clean_file_passes_every_check():
    report = validate(bronze({}, {"pitch_number": "2", "type": "S", "description": "foul"}), "2026-04-01")
    assert not report.blocked
    assert {r.status for r in report.results} == {PASS}
    assert report.null_columns == set()


def test_missing_required_column_stops_the_day_and_suggests_the_rename():
    report = validate(bronze().rename(columns={"at_bat_number": "at_bat_num"}), "2026-04-01")
    assert report.blocked
    assert status(report, "schema_drift.missing_required") == FAIL
    result = next(r for r in report.results if r.check_name == "schema_drift.missing_required")
    assert result.details["possible_renames"] == {"at_bat_number": "at_bat_num"}
    assert "renamed to at_bat_num?" in result.observed
    assert status(report, "schema_drift.new_column") == WARNED  # the renamed column also looks new


def test_type_change_on_a_required_column_stops_the_day():
    report = validate(bronze({"balls": "one"}, {"pitch_number": "2", "balls": "two"}), "2026-04-01")
    assert report.blocked
    assert status(report, "schema_drift.type_change") == FAIL


def test_type_change_on_an_optional_column_warns_and_loads_it_as_null():
    report = validate(bronze({"release_spin_rate": "high"}, {"pitch_number": "2", "release_spin_rate": "low"}), "d")
    assert not report.blocked
    assert status(report, "schema_drift.type_change") == WARNED
    assert report.null_columns == {"release_spin_rate"}
    silver = build_silver(bronze({"release_spin_rate": "high"}), frozenset(report.null_columns))
    assert silver.valid["release_spin_rate"].isna().all() and len(silver.quarantine) == 0


def test_new_unknown_column_warns_and_keeps_loading():
    frame = bronze()
    frame["pitch_tempo"] = "17.2"
    report = validate(frame, "2026-04-01")
    assert not report.blocked
    assert status(report, "schema_drift.new_column") == WARNED
    assert "pitch_tempo" in report.results[1].observed


def test_missing_optional_column_warns_and_loads_as_null():
    report = validate(bronze().drop(columns=["spin_axis"]), "2026-04-01")
    assert not report.blocked
    assert status(report, "schema_drift.missing_optional") == WARNED
    assert report.null_columns == {"spin_axis"}
    silver = build_silver(bronze().drop(columns=["spin_axis"]), frozenset(report.null_columns))
    assert "spin_axis" in silver.valid and silver.valid["spin_axis"].isna().all()


def test_missing_unused_column_only_warns():
    report = validate(bronze().drop(columns=["umpire"]), "2026-04-01")
    assert not report.blocked
    assert status(report, "schema_drift.missing_unused") == WARNED


def test_a_few_out_of_domain_values_warn_and_are_left_to_the_row_rules():
    rows = [{"pitch_number": str(i)} for i in range(1, 201)] + [{"pitch_number": "201", "balls": "4"}]
    report = validate(bronze(*rows), "2026-04-01")  # 1 of 201 rows = 0.5% <= 1%
    assert not report.blocked
    assert status(report, "contract.domains") == WARNED


def test_a_column_whose_meaning_changed_fails_the_domain_check():
    report = validate(bronze({"p_throws": "RHP"}, {"pitch_number": "2", "p_throws": "LHP"}), "2026-04-01")
    assert report.blocked
    assert status(report, "contract.domains") == FAIL


def test_nulls_in_a_non_nullable_required_column_fail_above_the_rate():
    report = validate(bronze({"inning": ""}), "2026-04-01")
    assert report.blocked
    assert status(report, "contract.nullability") == FAIL


def test_out_of_domain_optional_column_only_warns():
    report = validate(bronze({"zone": "10"}), "2026-04-01")  # there is no zone 10
    assert not report.blocked
    assert status(report, "contract.domains") == WARNED


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        (["1", "2", ""], "int"),
        (["1", "2.5"], "float"),
        (["2026-04-01"], "date"),
        (["L", "R"], "str"),
        (["", ""], "empty"),
        ([str(i) for i in range(199)] + ["x"], "int"),  # 1 stray value in 200 (99.5%) is a row problem, not drift
        ([str(i) for i in range(98)] + ["x", "y"], "str"),  # 2% non-numeric: the column changed
    ],
)
def test_type_inference(values, expected):
    assert infer_type(pd.Series(values, dtype=str), 0.99) == expected


def test_type_compatibility():
    assert compatible("float", "int")  # Savant writes 92 for 92.0
    assert not compatible("int", "float")
    assert compatible("str", "int") and compatible("int", "empty")
    assert not compatible("date", "str")


def test_schema_hash_changes_with_names_or_types_only():
    a = validate(bronze(), "d").schema["schema_hash"]
    assert validate(bronze({"release_speed": "99.0"}), "d").schema["schema_hash"] == a
    assert validate(bronze().rename(columns={"umpire": "ump"}), "d").schema["schema_hash"] != a
