"""Connections to the Iceberg catalog from the three engines used here: PyIceberg, Spark and DuckDB.

A **catalog** is the one thing every engine must agree on: it maps a table name (silver.pitches) to the location
of the table's current metadata file, and swaps that pointer atomically on each commit. The data and metadata
files themselves sit in object storage (RustFS, bucket `lakehouse`); each engine reads them directly. Here the
catalog is a REST service (the Iceberg REST catalog protocol), so any engine that speaks it can use the table.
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


def rest_catalog(name: str = "lakehouse"):
    from pyiceberg.catalog import load_catalog

    return load_catalog(name, type="rest", uri=config.ICEBERG_REST_URI, **s3_properties())


def pitches_table(catalog=None):
    return (catalog or rest_catalog()).load_table(config.ICEBERG_TABLE)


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
