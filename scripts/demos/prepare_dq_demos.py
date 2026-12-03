"""Build broken COPIES of real Bronze files for the data-quality failure demos (scripts/demos/dq_failure_demos.sh).

    python scripts/demos/prepare_dq_demos.py

Reads real Bronze (never writes to it) and writes to the demo buckets only:
    demo-bronze/statcast/game_date=2026-06-10/  a required column renamed (at_bat_number -> at_bat_num)
    demo-bronze/statcast/game_date=2026-06-11/  an extra, unknown column (pitch_clock_seconds)
    demo-bronze/statcast/game_date=2026-06-12/  70% of the rows removed: two games entirely, the rest at random
    demo-bronze/schedule/season=2026/schedule.json  copied unchanged (the source of truth for completeness)
    demo-bronze/_state/statcast_watermark.json  2026-07-01 (an old watermark for the in-season freshness demo)
"""

import io
import json

import numpy as np
import pandas as pd

from pipeline.common import config, storage

SOURCE = "bronze"
TARGET, TARGET_SILVER = "demo-bronze", "demo-silver"
DRIFT_DAY, NEW_COLUMN_DAY, VOLUME_DAY = "2026-06-10", "2026-06-11", "2026-06-12"
OLD_WATERMARK = "2026-07-01"
REMOVE_SHARE = 0.70
SEED = 2026


def read_day(client, day: str) -> pd.DataFrame:
    body = storage.get_bytes(client, SOURCE, f"statcast/game_date={day}/statcast.csv")
    return pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False, encoding="utf-8-sig")


def write_day(client, day: str, frame: pd.DataFrame) -> None:
    body = frame.to_csv(index=False).encode()
    storage.put_bytes(client, TARGET, f"statcast/game_date={day}/statcast.csv", body, "text/csv")


def remove_rows(frame: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    """Drop two whole games, then random rows from the others, until 70% of the day is gone."""
    rng = np.random.default_rng(SEED)
    games = sorted(frame["game_pk"].unique())
    dropped_games = games[:2]
    keep = frame[~frame["game_pk"].isin(dropped_games)]
    target_rows = round(len(frame) * (1 - REMOVE_SHARE))
    keep = keep.iloc[np.sort(rng.choice(len(keep), size=target_rows, replace=False))]
    return keep, dropped_games


def main() -> None:
    if config.BRONZE_BUCKET == TARGET or SOURCE == TARGET:
        raise SystemExit("refusing to run: the demo target must not be the real Bronze bucket")
    client = storage.s3_client()
    for bucket in (TARGET, TARGET_SILVER):
        try:
            client.head_bucket(Bucket=bucket)
        except Exception:  # noqa: BLE001 - missing bucket
            client.create_bucket(Bucket=bucket)

    schedule = storage.get_bytes(client, SOURCE, "schedule/season=2026/schedule.json")
    storage.put_bytes(client, TARGET, "schedule/season=2026/schedule.json", schedule, "application/json")

    drift = read_day(client, DRIFT_DAY).rename(columns={"at_bat_number": "at_bat_num"})
    write_day(client, DRIFT_DAY, drift)

    extra = read_day(client, NEW_COLUMN_DAY)
    extra["pitch_clock_seconds"] = "14.2"
    write_day(client, NEW_COLUMN_DAY, extra)

    full = read_day(client, VOLUME_DAY)
    cut, dropped_games = remove_rows(full)
    write_day(client, VOLUME_DAY, cut)

    storage.put_json(client, TARGET, "_state/statcast_watermark.json", {"last_game_date": OLD_WATERMARK})
    storage.put_json(
        client,
        TARGET,
        "_state/last_extract_run.json",
        {"dates": [DRIFT_DAY, NEW_COLUMN_DAY, VOLUME_DAY]},
    )
    print(
        json.dumps(
            {
                DRIFT_DAY: f"{len(drift)} rows, at_bat_number renamed to at_bat_num",
                NEW_COLUMN_DAY: f"{len(extra)} rows, extra column pitch_clock_seconds",
                VOLUME_DAY: f"{len(cut)} of {len(full)} rows kept ({len(cut) / len(full):.0%}); "
                f"games removed entirely: {dropped_games}",
                "watermark": OLD_WATERMARK,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
