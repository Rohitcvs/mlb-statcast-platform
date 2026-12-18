"""The Iceberg catalog switch (ICEBERG_CATALOG=rest|glue): which properties PyIceberg gets, without any AWS call.

Glue mode must never reuse the RustFS endpoint or keys (they would be sent to real AWS), must use the region and
warehouse configured for AWS, and must take its keys from the AWS profile. The loader and write-audit-publish only
call iceberg_catalog(), so these properties are the whole difference between writing locally and writing to AWS.
"""

from datetime import date

import pytest

from pipeline.common import config
from pipeline.lakehouse import catalog, reconcile

FAKE = {"access-key-id": "ASIAFAKE", "secret-access-key": "secret", "session-token": "token"}


@pytest.fixture
def glue_settings(monkeypatch):
    monkeypatch.setattr(config, "ICEBERG_CATALOG", "glue")
    monkeypatch.setattr(config, "LAKEHOUSE_WAREHOUSE", "s3://statcast-123456789012-warehouse/")
    monkeypatch.setattr(config, "LAKEHOUSE_AWS_REGION", "us-east-2")


def test_rest_is_the_default_and_points_at_rustfs(monkeypatch):
    monkeypatch.setattr(config, "ICEBERG_CATALOG", "rest")
    props = catalog.catalog_properties()
    assert props["type"] == "rest"
    assert props["uri"] == config.ICEBERG_REST_URI
    assert props["s3.endpoint"] == config.S3_ENDPOINT
    assert props["s3.path-style-access"] == "true"


def test_glue_uses_aws_region_warehouse_and_the_profiles_keys(glue_settings):
    props = catalog.catalog_properties(credentials=FAKE)
    assert props["type"] == "glue"
    assert props["warehouse"] == "s3://statcast-123456789012-warehouse"
    assert props["glue.region"] == props["s3.region"] == "us-east-2"
    assert props["glue.access-key-id"] == props["s3.access-key-id"] == "ASIAFAKE"
    assert props["glue.session-token"] == props["s3.session-token"] == "token"


def test_glue_never_carries_the_rustfs_endpoint_or_keys(glue_settings):
    props = catalog.catalog_properties(credentials=FAKE)
    assert "s3.endpoint" not in props and "s3.path-style-access" not in props and "uri" not in props
    assert config.AWS_ACCESS_KEY_ID not in props.values()
    assert config.AWS_SECRET_ACCESS_KEY not in props.values()


def test_long_lived_keys_have_no_session_token(glue_settings):
    props = catalog.catalog_properties(credentials={"access-key-id": "AKIA", "secret-access-key": "s"})
    assert "s3.session-token" not in props and "glue.session-token" not in props


def test_glue_resolves_keys_from_the_configured_profile(glue_settings, monkeypatch):
    seen = []
    monkeypatch.setattr(config, "LAKEHOUSE_AWS_PROFILE", "statcast-pipeline")
    monkeypatch.setattr(catalog, "aws_credentials", lambda profile: seen.append(profile) or FAKE)
    catalog.catalog_properties()
    assert seen == ["statcast-pipeline"]


def test_glue_without_a_profile_names_default_so_env_keys_are_never_used(glue_settings, monkeypatch):
    seen = []
    monkeypatch.setattr(config, "LAKEHOUSE_AWS_PROFILE", None)
    monkeypatch.setattr(catalog, "aws_credentials", lambda profile: seen.append(profile) or FAKE)
    catalog.catalog_properties()
    assert seen == ["default"]


def test_an_explicit_profile_ignores_the_rustfs_keys_in_the_environment(tmp_path, monkeypatch):
    """botocore drops environment credentials when a profile is named; this is what keeps RustFS keys off AWS."""
    pytest.importorskip("boto3")
    (tmp_path / "credentials").write_text("[default]\naws_access_key_id = AKIAPROFILE\naws_secret_access_key = s\n")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "rustfsadmin")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "rustfsadmin")
    assert catalog.aws_credentials("default")["access-key-id"] == "AKIAPROFILE"


def test_glue_without_an_s3_warehouse_is_refused(glue_settings, monkeypatch):
    monkeypatch.setattr(config, "LAKEHOUSE_WAREHOUSE", "")
    with pytest.raises(SystemExit, match="LAKEHOUSE_WAREHOUSE"):
        catalog.catalog_properties(credentials=FAKE)


def test_an_unknown_catalog_is_refused(monkeypatch):
    monkeypatch.setattr(config, "ICEBERG_CATALOG", "hive")
    with pytest.raises(SystemExit, match="rest' or 'glue"):
        catalog.catalog_properties()


def test_iceberg_catalog_hands_the_properties_to_load_catalog(monkeypatch):
    import pyiceberg.catalog

    captured = {}
    monkeypatch.setattr(catalog, "catalog_properties", lambda: {"type": "glue", "warehouse": "s3://w"})
    monkeypatch.setattr(pyiceberg.catalog, "load_catalog", lambda name, **props: captured.update(name=name, **props))
    catalog.iceberg_catalog()
    assert captured == {"name": "lakehouse", "type": "glue", "warehouse": "s3://w"}


@pytest.mark.parametrize(
    ("start", "end", "expected"),
    [
        (None, None, (date(2026, 1, 1), date(2026, 12, 31))),
        (date(2026, 4, 1), date(2026, 4, 30), (date(2026, 4, 1), date(2026, 4, 30))),
        (date(2025, 12, 1), date(2027, 1, 31), (date(2026, 1, 1), date(2026, 12, 31))),  # clipped to the season
    ],
)
def test_reconcile_window(start, end, expected):
    assert reconcile.window(2026, start, end) == expected


def test_opening_an_existing_table_writes_no_new_metadata(tmp_path):
    """On Glue a failed create would leave an orphan metadata.json in S3; create_table must read first."""
    pytest.importorskip("sqlalchemy")
    from pyiceberg.catalog.sql import SqlCatalog

    from pipeline.lakehouse.table import create_table

    sql = SqlCatalog("t", uri=f"sqlite:///{tmp_path / 'c.db'}", warehouse=(tmp_path / "wh").as_uri())
    first = create_table(sql, "silver.pitches")
    files = sorted(p.name for p in (tmp_path / "wh").rglob("*.metadata.json"))
    again = create_table(sql, "silver.pitches")
    assert again.metadata_location == first.metadata_location
    assert sorted(p.name for p in (tmp_path / "wh").rglob("*.metadata.json")) == files == files[:1]
