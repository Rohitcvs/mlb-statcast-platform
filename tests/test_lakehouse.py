"""The Iceberg table, loader, write-audit-publish and reconciliation, against a local SQLite catalog.

No REST catalog, object store or Spark: PyIceberg's SqlCatalog keeps the catalog in a SQLite file and the table
in a local folder, which exercises the same table format, snapshots and branches.
"""

import io
from datetime import date

import pandas as pd
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import BooleanType

from pipeline.common.schedule import ScheduledGame
from pipeline.lakehouse import reconcile, wap
from pipeline.lakehouse import table as lh
from pipeline.quality.results import PASS
from pipeline.transform.build_silver import build_silver
from tests.conftest import raw_rows

pytestmark = pytest.mark.filterwarnings("ignore:Delete operation did not match any records")

DAY1, DAY2 = date(2026, 4, 1), date(2026, 4, 2)


def silver_day(day: date, game_pk: int, pitches: int = 3, **override) -> pd.DataFrame:
    """A Silver day as load_iceberg reads it: built by build_silver, then through Parquet and back."""
    rows = [
        {
            "game_pk": str(game_pk),
            "game_date": day.isoformat(),
            "at_bat_number": str(1 + i // 2),
            "pitch_number": str(1 + i % 2),
            **override,
        }
        for i in range(pitches)
    ]
    built = build_silver(raw_rows(*rows))
    assert built.quarantine.empty
    buffer = io.BytesIO()
    built.valid.to_parquet(buffer, index=False)
    return pd.read_parquet(io.BytesIO(buffer.getvalue()))


@pytest.fixture
def table(tmp_path):
    catalog = SqlCatalog(
        "test", uri=f"sqlite:///{tmp_path / 'catalog.db'}", warehouse=(tmp_path / "warehouse").as_uri()
    )
    return lh.create_table(catalog, "silver.pitches")


def rows(table, snapshot_id=None, **scan) -> pd.DataFrame:
    return table.scan(snapshot_id=snapshot_id, **scan).to_pandas()


# ------------------------------------------------------------------ schema and partitioning


def test_the_table_schema_has_exactly_silvers_columns():
    silver = silver_day(DAY1, 823001)
    assert [f.name for f in lh.pitch_schema().fields] == list(silver.columns)
    assert lh.pitch_schema().identifier_field_names() == set(lh.KEY)


def test_partitioning_is_hidden_a_month_transform_of_game_date(table):
    (field,) = table.spec().fields
    assert (str(field.transform), field.name) == ("month", "game_date_month")
    assert "game_date_month" not in table.schema().column_names  # no partition column for queries to know about


def test_a_silver_column_the_table_lacks_is_refused():
    with pytest.raises(ValueError, match="evolve the schema first"):
        lh.to_arrow(silver_day(DAY1, 823001).assign(new_metric=1.0), lh.pitch_schema())


# ------------------------------------------------------------------ the per-day write


def test_rewriting_a_day_replaces_it_and_leaves_other_days_alone(table):
    lh.write_day(table, DAY1, silver_day(DAY1, 823001, pitches=3))
    lh.write_day(table, DAY2, silver_day(DAY2, 823002, pitches=2))
    lh.write_day(table, DAY1, silver_day(DAY1, 823001, pitches=4))  # a rerun with a corrected day

    got = rows(table).groupby("game_date").size()
    assert got.to_dict() == {DAY1: 4, DAY2: 2}
    # The rerun is one atomic commit of two snapshots: delete the day's old file, then append the new one.
    # Readers of main never see the in-between state.
    assert [s.summary.operation.value for s in table.snapshots()] == ["append", "append", "delete", "append"]
    assert [e.snapshot_id for e in table.metadata.snapshot_log][-1] == table.current_snapshot().snapshot_id
    assert table.current_snapshot().summary["pipeline.game-date"] == DAY1.isoformat()


def test_a_date_filter_prunes_to_the_month_partition(table):
    may = date(2026, 5, 1)
    lh.write_day(table, DAY1, silver_day(DAY1, 823001))
    lh.write_day(table, may, silver_day(may, 823100))
    all_files = list(table.scan().plan_files())
    in_may = list(table.scan(row_filter=f"game_date = '{may.isoformat()}'").plan_files())
    assert (len(all_files), len(in_may)) == (2, 1)


def test_rewriting_a_day_inside_a_compacted_month_file_keeps_the_other_days(table):
    # After compaction one file holds many days: replacing one day rewrites that file without it (copy-on-write).
    both = pd.concat([silver_day(DAY1, 823001, pitches=3), silver_day(DAY2, 823002, pitches=2)], ignore_index=True)
    table.append(lh.to_arrow(both, table.schema()))
    assert len(list(table.scan().plan_files())) == 1

    lh.write_day(table, DAY1, silver_day(DAY1, 823001, pitches=1))

    assert rows(table).groupby("game_date").size().to_dict() == {DAY1: 1, DAY2: 2}


def test_time_travel_reads_the_table_as_of_an_earlier_snapshot(table):
    lh.write_day(table, DAY1, silver_day(DAY1, 823001, pitches=3))
    before = table.current_snapshot().snapshot_id
    lh.write_day(table, DAY1, silver_day(DAY1, 823001, pitches=1))
    assert (len(rows(table, before)), len(rows(table))) == (3, 1)


def test_an_added_column_is_metadata_only_and_old_snapshots_still_read(table):
    lh.write_day(table, DAY1, silver_day(DAY1, 823001))
    files_before = {t.file.file_path for t in table.scan().plan_files()}
    old = table.current_snapshot().snapshot_id

    with table.update_schema() as update:
        update.add_column("is_automatic_pitch", BooleanType())

    assert {t.file.file_path for t in table.scan().plan_files()} == files_before  # nothing rewritten
    assert rows(table)["is_automatic_pitch"].isna().all()  # old files read the new column as null
    # Time travel reads a snapshot with the schema it was written with: the old snapshot has no such column.
    assert "is_automatic_pitch" not in rows(table, old).columns and len(rows(table, old)) == 3
    lh.write_day(table, DAY2, silver_day(DAY2, 823002))  # Silver without the column still loads


# ------------------------------------------------------------------ write-audit-publish


def game(pk: int, day: date, home: int = 0, away: int = 0) -> ScheduledGame:
    return ScheduledGame(pk, day, "T-Mobile Park", "Final", home_score=home, away_score=away)


def test_gold_games_rebuilds_pitches_innings_and_final_score():
    pitches = pd.DataFrame(
        {
            "game_pk": [1, 1, 1],
            "game_date": [DAY1] * 3,
            "inning": [1, 1, 2],
            "inning_topbot": ["Top", "Bot", "Top"],
            "home_score": [0, 0, 2],
            "away_score": [0, 0, 0],
            "bat_score": [0, 0, 0],
            "post_bat_score": [0, 2, 1],
        }
    )
    assert wap.gold_games(pitches) == [wap.GoldGame(1, DAY1, 3, 3, home_final=2, away_final=1)]


def test_a_branch_write_is_invisible_on_main_until_published(table):
    lh.write_day(table, DAY1, silver_day(DAY1, 823001))
    main_before = table.current_snapshot().snapshot_id
    wap.create_branch(table, "audit")
    lh.write_day(table, DAY2, silver_day(DAY2, 823002), branch="audit")
    table.refresh()
    assert table.current_snapshot().snapshot_id == main_before
    assert len(rows(table)) == 3

    results = wap.audit(table, "audit", [game(823002, DAY2)], DAY2, DAY2)
    assert {r.check_name: r.status for r in results if r.severity == "error"} == {
        "completeness.missing_games": PASS,
        "completeness.unscheduled_games": PASS,
        "completeness.final_score": PASS,
    }
    published = wap.publish_if_clean(table, "audit", results)

    assert published == table.current_snapshot().snapshot_id != main_before
    assert len(rows(table)) == 6
    assert "audit" not in table.metadata.refs


def test_a_failing_audit_stays_off_main(table):
    lh.write_day(table, DAY1, silver_day(DAY1, 823001))
    main_before = table.current_snapshot().snapshot_id
    wap.create_branch(table, "audit")
    lh.write_day(table, DAY2, silver_day(DAY2, 823002), branch="audit")
    table.refresh()
    # The official score says the home team scored 3: the branch's pitches don't reach it, so pitches are missing.
    results = wap.audit(table, "audit", [game(823002, DAY2, home=3), game(823003, DAY2)], DAY2, DAY2)

    assert {r.check_name for r in wap.failures(results)} == {"completeness.missing_games", "completeness.final_score"}
    assert wap.publish_if_clean(table, "audit", results) is None
    table.refresh()
    assert table.current_snapshot().snapshot_id == main_before
    assert "audit" in table.metadata.refs  # kept for inspection


def test_publishing_refuses_to_drop_a_commit_made_to_main_meanwhile(table):
    lh.write_day(table, DAY1, silver_day(DAY1, 823001))
    wap.create_branch(table, "audit")
    lh.write_day(table, DAY2, silver_day(DAY2, 823002), branch="audit")
    lh.write_day(table, DAY1, silver_day(DAY1, 823001, pitches=1))  # someone else commits to main
    with pytest.raises(RuntimeError, match="main moved"):
        wap.fast_forward(table, "audit")
    assert len(rows(table)) == 1


# ------------------------------------------------------------------ reconciliation


def test_reconciliation_reports_games_that_differ():
    r = reconcile.compare(2026, {1: 300, 2: 280}, {1: 300, 2: 281, 3: 250})
    assert (r.iceberg_rows, r.gold_rows, r.iceberg_games, r.gold_games) == (580, 831, 2, 3)
    assert r.differing == {2: (280, 281), 3: (0, 250)} and not r.ok
    assert reconcile.compare(2026, {1: 300}, {1: 300}).ok


def test_reconciliation_counts_from_pyiceberg(table):
    lh.write_day(table, DAY1, silver_day(DAY1, 823001, pitches=3))
    lh.write_day(table, date(2025, 9, 1), silver_day(date(2025, 9, 1), 776001, pitches=2))
    assert reconcile.iceberg_counts_pyiceberg(table, 2026) == {823001: 3}
    assert reconcile.iceberg_counts_pyiceberg(table, 2025) == {776001: 2}


# ------------------------------------------------------------------ run_wap outcomes (the DAG's silver.publish)


def bootstrapped(table):
    """main needs a first snapshot to branch from (load_iceberg's bootstrap load); another month here."""
    lh.write_day(table, date(2026, 3, 30), silver_day(date(2026, 3, 30), 822999))
    return table


def test_run_wap_on_an_empty_table_asks_for_the_bootstrap_load(table):
    with pytest.raises(RuntimeError, match="bootstrap"):
        wap.run_wap(table, DAY1, DAY1, "audit-a", [game(823001, DAY1)], {DAY1: silver_day(DAY1, 823001)})


def test_run_wap_publishes_then_a_rerun_of_the_same_day_is_unchanged(table):
    bootstrapped(table)
    staged = {DAY1: silver_day(DAY1, 823001)}
    assert wap.run_wap(table, DAY1, DAY1, "audit-a", [game(823001, DAY1)], staged) == "published"
    table.refresh()
    snapshot = table.current_snapshot().snapshot_id

    # The same rows again (a retry, a backfill run twice): nothing is written, main keeps its snapshot.
    again = {DAY1: silver_day(DAY1, 823001)}
    assert wap.run_wap(table, DAY1, DAY1, "audit-b", [game(823001, DAY1)], again) == "unchanged"
    table.refresh()
    assert table.current_snapshot().snapshot_id == snapshot
    assert "audit-b" not in table.metadata.refs


def test_run_wap_with_changed_rows_publishes_a_new_snapshot(table):
    bootstrapped(table)
    wap.run_wap(table, DAY1, DAY1, "audit-a", [game(823001, DAY1)], {DAY1: silver_day(DAY1, 823001)})
    table.refresh()
    before = table.current_snapshot().snapshot_id
    corrected = {DAY1: silver_day(DAY1, 823001, pitches=4)}
    assert wap.run_wap(table, DAY1, DAY1, "audit-b", [game(823001, DAY1)], corrected) == "published"
    table.refresh()
    assert table.current_snapshot().snapshot_id != before
    assert len(rows(table, row_filter=f"game_date = '{DAY1}'")) == 4


def test_run_wap_keeps_a_truncated_game_off_main(table):
    bootstrapped(table)
    wap.run_wap(table, DAY1, DAY1, "audit-a", [game(823001, DAY1)], {DAY1: silver_day(DAY1, 823001)})
    table.refresh()
    before = table.current_snapshot().snapshot_id
    bad = {DAY2: wap.truncate_game(silver_day(DAY2, 823002, pitches=4))}
    assert len(bad[DAY2]) == 2
    # The schedule also lists a game the day doesn't have at all: the audit fails, main stays where it was.
    outcome = wap.run_wap(table, DAY2, DAY2, "audit-b", [game(823002, DAY2), game(823003, DAY2)], bad)
    assert outcome == "failed"
    table.refresh()
    assert table.current_snapshot().snapshot_id == before
    assert "audit-b" in table.metadata.refs


def test_read_day_returns_silver_dtypes_and_none_for_an_empty_day(table):
    lh.write_day(table, DAY1, silver_day(DAY1, 823001))
    day = lh.read_day(table, DAY1)
    assert len(day) == 3
    assert str(day["game_pk"].dtype) == "Int64"  # nullable integers, never float64 (bigint COPY would reject 3.0)
    assert lh.read_day(table, DAY2) is None
