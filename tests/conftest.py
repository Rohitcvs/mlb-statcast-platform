"""Shared test helpers: synthetic Statcast rows and in-memory fakes for S3 and HTTP (no network, no Docker)."""

import json

import pandas as pd
import pytest
from botocore.exceptions import ClientError

from pipeline.transform.build_silver import COLUMNS

GOOD_PITCH = {
    "game_pk": "823001",
    "game_date": "2026-04-01",
    "at_bat_number": "1",
    "pitch_number": "1",
    "pitcher": "111",
    "batter": "222",
    "fielder_2": "333",
    "p_throws": "R",
    "stand": "L",
    "home_team": "SEA",
    "away_team": "NYY",
    "inning": "1",
    "inning_topbot": "Top",
    "outs_when_up": "0",
    "home_score": "0",
    "away_score": "0",
    "bat_score": "0",
    "post_bat_score": "0",
    "pitch_type": "FF",
    "release_speed": "95.1",
    "release_spin_rate": "2300",
    "balls": "0",
    "strikes": "0",
    "type": "B",
    "description": "ball",
}


def raw_rows(*overrides: dict) -> pd.DataFrame:
    """A Bronze-shaped frame (all strings, every curated column) with one row per override dict."""
    rows = []
    for override in overrides:
        row = {column: "" for column in COLUMNS}
        row.update(GOOD_PITCH)
        row.update(override)
        rows.append(row)
    return pd.DataFrame(rows, dtype=str)


@pytest.fixture
def raw():
    return raw_rows


class FakeS3:
    """Just enough of the boto3 S3 client for the pipeline code: put/get/delete objects."""

    def __init__(self):
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, Bucket, Key, Body, ContentType=None):
        self.objects[(Bucket, Key)] = Body

    def get_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        body = self.objects[(Bucket, Key)]

        class _Body:
            def read(self):
                return body

        return {"Body": _Body()}

    def delete_object(self, Bucket, Key):
        self.objects.pop((Bucket, Key), None)

    def json(self, bucket, key):
        return json.loads(self.objects[(bucket, key)])


class FakeResponse:
    def __init__(self, content: bytes, status: int = 200):
        self.content = content
        self.status_code = status

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    """Answers URLs by substring match; records every URL requested."""

    def __init__(self, routes: dict[str, bytes]):
        self.routes = routes
        self.requested: list[str] = []

    def get(self, url, timeout=None):
        self.requested.append(url)
        for fragment, body in self.routes.items():
            if fragment in url:
                return FakeResponse(body)
        return FakeResponse(b"not found", status=404)


@pytest.fixture
def s3():
    return FakeS3()
