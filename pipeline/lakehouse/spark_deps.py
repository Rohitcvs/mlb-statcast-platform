"""Iceberg version and the JVM packages Spark needs for it, in one place (no imports: the Dockerfile runs it).

The Dockerfile resolves these at build time into IVY_DIR, so Spark starts without downloading anything.
"""

ICEBERG_VERSION = "1.12.0"
PACKAGES = ",".join(
    [
        # Iceberg's Spark integration: the catalog, SQL extensions (CALL procedures, branches, partition DDL).
        f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION}",
        # S3FileIO and the AWS SDK it needs, shaded: Iceberg talks to S3 itself, no Hadoop s3a involved.
        f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
    ]
)
IVY_DIR = "/opt/ivy"
