"""Thin wrappers around boto3 so the rest of the code reads like 'put this object' / 'get that object'."""

import json

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from pipeline.common import config


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT,
        aws_access_key_id=config.AWS_ACCESS_KEY_ID,
        aws_secret_access_key=config.AWS_SECRET_ACCESS_KEY,
        region_name=config.AWS_REGION,
        # RustFS, like MinIO, serves buckets at http://host/bucket/key rather than bucket.host
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5, "mode": "standard"}),
    )


def put_bytes(client, bucket: str, key: str, body: bytes, content_type: str) -> None:
    client.put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)


def get_bytes(client, bucket: str, key: str) -> bytes | None:
    """Return the object's bytes, or None if it doesn't exist."""
    try:
        return client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise


def put_json(client, bucket: str, key: str, payload) -> None:
    put_bytes(client, bucket, key, json.dumps(payload, indent=2).encode(), "application/json")


def get_json(client, bucket: str, key: str):
    body = get_bytes(client, bucket, key)
    return None if body is None else json.loads(body)


def delete(client, bucket: str, key: str) -> None:
    # S3 DeleteObject succeeds even when the key is already gone, so this is idempotent.
    client.delete_object(Bucket=bucket, Key=key)


def partition_key(prefix: str, day, filename: str) -> str:
    """Hive-style partition path, e.g. statcast/game_date=2026-03-26/statcast.csv."""
    return f"{prefix}/game_date={day.isoformat()}/{filename}"
