import pytest

from pipeline.load.load_postgres import upsert_sql
from pipeline.load.migrate import checksum, discover


def test_upsert_updates_only_non_key_columns_and_skips_unchanged_rows():
    text = upsert_sql("gold.dim_game", ["game_pk", "venue", "home_team"], ["game_pk"]).as_string()
    assert 'INSERT INTO "gold"."dim_game" ("game_pk", "venue", "home_team") VALUES (%s, %s, %s)' in text
    assert 'ON CONFLICT ("game_pk") DO UPDATE SET "venue" = EXCLUDED."venue", "home_team" = EXCLUDED."home_team"' in (
        text
    )
    assert '"game_pk" = EXCLUDED' not in text  # the key itself is never rewritten
    assert 'WHERE ("dim_game"."venue", "dim_game"."home_team") IS DISTINCT FROM (EXCLUDED."venue"' in text
    assert "RETURNING (xmax = 0) AS inserted" in text


def test_upsert_from_staging_table():
    query = upsert_sql("gold.fact_pitch", ["game_pk", "speed"], ["game_pk"], source="stage", touch="loaded_at")
    text = query.as_string()
    assert 'SELECT "game_pk", "speed" FROM "stage"' in text
    assert '"loaded_at" = now()' in text


def test_upsert_rejects_key_not_in_columns():
    with pytest.raises(ValueError):
        upsert_sql("gold.dim_game", ["venue"], ["game_pk"])


def test_migrations_are_discovered_in_version_order(tmp_path):
    for name in ["002_b.sql", "001_a.sql", "README.sql", "010_c.sql"]:
        (tmp_path / name).write_text("SELECT 1;")
    assert [v for v, _ in discover(tmp_path)] == ["001", "002", "010"]


def test_duplicate_migration_versions_are_rejected(tmp_path):
    (tmp_path / "001_a.sql").write_text("SELECT 1;")
    (tmp_path / "001_b.sql").write_text("SELECT 1;")
    with pytest.raises(ValueError, match="share version 001"):
        discover(tmp_path)


def test_migration_checksum_ignores_line_ending_style(tmp_path):
    (tmp_path / "lf.sql").write_bytes(b"CREATE TABLE t (id int);\nSELECT 1;\n")
    (tmp_path / "crlf.sql").write_bytes(b"CREATE TABLE t (id int);\r\nSELECT 1;\r\n")
    assert checksum(tmp_path / "lf.sql") == checksum(tmp_path / "crlf.sql")
