"""Connections to the Iceberg catalog from the three engines used here: PyIceberg, Spark and DuckDB.

A **catalog** is the one thing every engine must agree on: it maps a table name (silver.pitches) to the location
of the table's current metadata file, and swaps that pointer atomically on each commit. The data and metadata
files themselves sit in object storage (RustFS, bucket `lakehouse`); each engine reads them directly. Here the
catalog is a REST service (the Iceberg REST catalog protocol), so any engine that speaks it can use the table.

Two catalogs, one code path: ICEBERG_CATALOG=rest (default) is the local REST catalog on RustFS; ICEBERG_CATALOG=glue
is the AWS Glue Data Catalog with the table in S3 (Phase 7, infra/terraform). The loader and write-audit-publish
only call iceberg_catalog(), so the same code writes either one. Spark and DuckDB here stay on the REST catalog;
on AWS, Athena is the query engine.
"""

from pipeline.common import config


def s3_properties() -> dict[str, str]:
    """PyIceberg's FileIO settings for RustFS (path-style URLs: http://host/bucket/key)."""
    return {
        "s3.endpoint": config.S3_ENDPOINT,
        "s3.access-key-id": config.AWS_ACCESS_KEY_ID,
        "s3.secret-access-key": config.AWS_SECRET_ACCESS_KEY,
        "s3.region": config.AWS_REGION,
        "s3.path-style-access": "true",
    }


def aws_credentials(profile: str) -> dict[str, str]:
    """Temporary or long-lived keys for an AWS CLI profile, resolved by boto3 (SSO, assume-role and plain keys alike).

    Passed to PyIceberg explicitly because the containers also set AWS_ACCESS_KEY_ID to the RustFS keys, which the
    default credential chain would otherwise pick up and send to real AWS.
    """
    import boto3

    creds = boto3.Session(profile_name=profile).get_credentials()
    if creds is None:
        raise SystemExit(f"No AWS credentials for profile {profile}; run `aws sso login` or set one up")
    frozen = creds.get_frozen_credentials()
    keys = {"access-key-id": frozen.access_key, "secret-access-key": frozen.secret_key}
    if frozen.token:
        keys["session-token"] = frozen.token
    return keys


def catalog_properties(kind: str | None = None, credentials: dict[str, str] | None = None) -> dict[str, str]:
    """load_catalog() properties for the configured catalog: the local REST catalog, or AWS Glue.

    `credentials` (glue only) defaults to the LAKEHOUSE_AWS_PROFILE profile's; tests pass fake ones.
    """
    kind = kind or config.ICEBERG_CATALOG
    if kind == "rest":
        return {"type": "rest", "uri": config.ICEBERG_REST_URI, **s3_properties()}
    if kind == "glue":
        if not config.LAKEHOUSE_WAREHOUSE.startswith("s3://"):
            raise SystemExit("ICEBERG_CATALOG=glue needs LAKEHOUSE_WAREHOUSE=s3://<warehouse bucket>")
        # Always a named profile ("default" if none is set): with an explicit profile, botocore skips the
        # environment-variable credentials, which in the containers are the RustFS keys.
        creds = credentials if credentials is not None else aws_credentials(config.LAKEHOUSE_AWS_PROFILE or "default")
        region = config.LAKEHOUSE_AWS_REGION
        # Real S3: no endpoint override and virtual-hosted URLs, unlike RustFS. The same keys sign Glue and S3 calls.
        return {
            "type": "glue",
            "warehouse": config.LAKEHOUSE_WAREHOUSE.rstrip("/"),
            "glue.region": region,
            "s3.region": region,
            **{f"glue.{k}": v for k, v in creds.items()},
            **{f"s3.{k}": v for k, v in creds.items()},
        }
    raise SystemExit(f"ICEBERG_CATALOG must be 'rest' or 'glue', not {kind!r}")


def iceberg_catalog(name: str = "lakehouse"):
    """The PyIceberg catalog chosen by ICEBERG_CATALOG (rest by default)."""
    from pyiceberg.catalog import load_catalog

    return load_catalog(name, **catalog_properties())


def pitches_table(catalog=None):
    return (catalog or iceberg_catalog()).load_table(config.ICEBERG_TABLE)


def spark_session(app_name: str = "lakehouse", catalog: str = "lakehouse"):
    """A local Spark 4.1 session with the REST catalog mounted as `lakehouse` and Iceberg's SQL extensions.

    The extensions add the Iceberg-only SQL: CALL procedures (fast_forward, rollback, rewrite_data_files,
    expire_snapshots), ALTER TABLE ... ADD/REPLACE PARTITION FIELD, CREATE BRANCH/TAG, and so on.
    """
    from pyspark.sql import SparkSession

    from pipeline.lakehouse import spark_deps

    prefix = f"spark.sql.catalog.{catalog}"
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.jars.packages", spark_deps.PACKAGES)
        .config("spark.jars.ivy", spark_deps.IVY_DIR)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{prefix}.type", "rest")
        .config(f"{prefix}.uri", config.ICEBERG_REST_URI)
        .config(f"{prefix}.warehouse", f"s3://{config.LAKEHOUSE_BUCKET}/")
        .config(f"{prefix}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{prefix}.s3.endpoint", config.S3_ENDPOINT)
        .config(f"{prefix}.s3.path-style-access", "true")
        .config(f"{prefix}.s3.access-key-id", config.AWS_ACCESS_KEY_ID)
        .config(f"{prefix}.s3.secret-access-key", config.AWS_SECRET_ACCESS_KEY)
        .config(f"{prefix}.client.region", config.AWS_REGION)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def duckdb_connection(catalog: str = "lakehouse"):
    """DuckDB with the REST catalog attached as `lakehouse` (read-only use here)."""
    import duckdb

    host = config.S3_ENDPOINT.split("://", 1)[-1]
    con = duckdb.connect()
    for ext in ("httpfs", "avro", "iceberg"):
        con.load_extension(ext)
    con.execute(
        f"""CREATE SECRET rustfs (TYPE s3, KEY_ID '{config.AWS_ACCESS_KEY_ID}',
            SECRET '{config.AWS_SECRET_ACCESS_KEY}', REGION '{config.AWS_REGION}', ENDPOINT '{host}',
            URL_STYLE 'path', USE_SSL {str(config.S3_ENDPOINT.startswith("https")).lower()})"""
    )
    con.execute(
        f"""ATTACH '{config.LAKEHOUSE_BUCKET}' AS {catalog}
            (TYPE iceberg, ENDPOINT '{config.ICEBERG_REST_URI}', AUTHORIZATION_TYPE 'none')"""
    )
    return con
