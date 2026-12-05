"""Spark version and the JVM packages the job needs, in one place.

The Dockerfile resolves these at build time into IVY_DIR, so the job starts without downloading anything.
"""

SPARK_VERSION = "4.2.1"  # must equal the pinned pyspark version (pipeline/stream/requirements.txt)
PACKAGES = ",".join(
    [
        f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}",  # Kafka source and sink
        "org.postgresql:postgresql:42.7.15",  # JDBC driver for the season baselines (stream-static join)
    ]
)
IVY_DIR = "/opt/ivy"
