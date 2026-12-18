"""Settings come from environment variables with localhost defaults.

Run a job on your machine and it talks to the Compose services through their published ports;
run it inside Compose and docker-compose.yml points the same variables at the service names.
"""

import os

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "rustfsadmin")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "rustfsadmin")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze")
SILVER_BUCKET = os.getenv("SILVER_BUCKET", "silver")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "statcast")
POSTGRES_USER = os.getenv("POSTGRES_USER", "statcast")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "statcast")

SEASON = int(os.getenv("MLB_SEASON", "2026"))

# Phase 4 streaming. Inside Compose the broker is kafka:9092; from the host it is the EXTERNAL listener.
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
PITCHES_TOPIC = os.getenv("PITCHES_TOPIC", "pitches")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "pitches_dlq")

# Phase 5 lakehouse: an Iceberg REST catalog; table data and metadata live in this bucket.
ICEBERG_REST_URI = os.getenv("ICEBERG_REST_URI", "http://localhost:8181")
LAKEHOUSE_BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
ICEBERG_TABLE = os.getenv("ICEBERG_TABLE", "silver.pitches")  # namespace.table

# Phase 7: which Iceberg catalog PyIceberg writes through. "rest" (default) is the local REST catalog with data on
# RustFS; "glue" is the AWS Glue Data Catalog with data in a real S3 bucket. In glue mode the table lives at
# s3://LAKEHOUSE_WAREHOUSE/... and AWS credentials come from LAKEHOUSE_AWS_PROFILE (an AWS CLI/SSO profile, e.g.
# one that assumes the Terraform-managed pipeline role), never from the RustFS keys above.
ICEBERG_CATALOG = os.getenv("ICEBERG_CATALOG", "rest")
LAKEHOUSE_WAREHOUSE = os.getenv("LAKEHOUSE_WAREHOUSE", "")  # glue: s3://<warehouse bucket>
LAKEHOUSE_AWS_PROFILE = os.getenv("LAKEHOUSE_AWS_PROFILE") or None
LAKEHOUSE_AWS_REGION = os.getenv("LAKEHOUSE_AWS_REGION", "us-east-2")

# Identifies this client to MLB and Baseball Savant without any personal details.
USER_AGENT = os.getenv("HTTP_USER_AGENT", "statcast-batch-loader/0.1 (educational data pipeline; python-requests)")


def postgres_conninfo() -> str:
    return (
        f"host={POSTGRES_HOST} port={POSTGRES_PORT} dbname={POSTGRES_DB} "
        f"user={POSTGRES_USER} password={POSTGRES_PASSWORD}"
    )
