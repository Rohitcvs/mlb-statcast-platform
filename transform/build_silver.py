"""Transform: Bronze CSV -> typed, deduplicated, validated Silver Parquet (+ quarantine).

    python transform/build_silver.py                                    # dates from the last extract run
    python transform/build_silver.py --start-date 2026-03-25 --end-date 2026-03-31

Silver layout:
    s3://silver/statcast/game_date=YYYY-MM-DD/statcast.parquet       valid rows, one file per day
    s3://silver/_quarantine/game_date=YYYY-MM-DD/quarantine.parquet  rejected rows + `reason`
    s3://silver/_state/last_transform_run.json                       dates written (load's default input)

Each day's files are fully rewritten on every run, so reruns are idempotent.
"""

import argparse
import io
import logging
from collections import Counter
from datetime import date, datetime, timezone

import pandas as pd
import pyarrow as pa

from common import config, storage
from common.dates import date_range, parse_date

log = logging.getLogger("transform")

# The curated Silver contract: column -> type. Names are the CSV export headers
# (https://baseballsavant.mlb.com/csv-docs; the docs call two of them release_spin and hit_distance).
COLUMNS: dict[str, str] = {
    # Natural key: one pitch = (game, plate appearance in the game, pitch within the plate appearance)
    "game_pk": "int",
    "game_date": "date",
    "at_bat_number": "int",
    "pitch_number": "int",
    # Who
    "pitcher": "int",
    "batter": "int",
    "fielder_2": "int",  # catcher
    "p_throws": "str",
    "stand": "str",  # side the batter stood on for this pitch (switch hitters change)
    # Game state before the pitch
    "home_team": "str",
    "away_team": "str",
    "inning": "int",
    "inning_topbot": "str",
    "outs_when_up": "int",
    "balls": "int",
    "strikes": "int",
    "home_score": "int",
    "away_score": "int",
    "on_1b": "int",
    "on_2b": "int",
    "on_3b": "int",
    # The pitch itself
    "pitch_type": "str",  # FF four-seam, SI sinker, SL slider, CH changeup, CU curveball, EP eephus, ...
    "pitch_name": "str",
    "release_speed": "float",  # mph out of the hand
    "effective_speed": "float",  # mph adjusted for extension (how fast it looks to the hitter)
    "release_spin_rate": "float",  # rpm
    "spin_axis": "float",  # degrees, 180 = pure backspin
    "release_extension": "float",  # feet in front of the rubber at release
    "release_pos_x": "float",
    "release_pos_z": "float",
    "pfx_x": "float",  # horizontal movement vs. a spinless pitch, feet
    "pfx_z": "float",  # vertical movement vs. a spinless pitch, feet
    "plate_x": "float",  # where it crossed the plate, feet from center (catcher's view)
    "plate_z": "float",  # height at the plate, feet
    "sz_top": "float",
    "sz_bot": "float",
    "zone": "int",
    # Outcome
    "type": "str",  # B ball, S strike (incl. fouls), X ball in play
    "description": "str",  # pitch result: ball, called_strike, foul, hit_into_play, ...
    "events": "str",  # plate-appearance result on its last pitch: single, strikeout, ...
    "bb_type": "str",  # ground_ball, line_drive, fly_ball, popup
    "launch_speed": "float",  # exit velocity, mph
    "launch_angle": "float",  # degrees
    "launch_speed_angle": "int",  # 1 weak ... 6 barrel
    "hit_distance_sc": "float",  # feet
    "estimated_ba_using_speedangle": "float",  # xBA
    "estimated_woba_using_speedangle": "float",  # xwOBA
    "woba_value": "float",
    "woba_denom": "float",
    "babip_value": "float",
    "iso_value": "float",
    "delta_run_exp": "float",  # change in run expectancy caused by this pitch
}
KEY = ["game_pk", "at_bat_number", "pitch_number"]
REQUIRED = KEY + ["game_date", "pitcher", "batter", "home_team", "away_team"]

# Pitch descriptions where the bat touched the ball. Statcast measures exit velocity on most fouls
# (type = S) as well as on balls in play (type = X), so launch_speed is legitimate on all of these.
CONTACT_DESCRIPTIONS = {"hit_into_play", "foul", "foul_bunt", "foul_tip", "bunt_foul_tip", "foul_pitchout"}

# Nullable dtypes: a missing exit velocity stays <NA> instead of turning an int column into floats.
PANDAS_DTYPES = {"int": "Int64", "float": "Float64", "str": "string", "date": pd.ArrowDtype(pa.date32())}


def enforce_types(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    """Cast the curated columns. Returns (typed frame, per-row reason for any value that failed to parse).

    Values that can't be parsed are NOT silently turned into nulls: the row is flagged so it gets quarantined.
    """
    missing = [c for c in COLUMNS if c not in raw.columns]
    if missing:
        raise ValueError(f"Bronze CSV is missing curated columns: {missing}")

    typed = pd.DataFrame(index=raw.index)
    reasons = pd.Series("", index=raw.index, dtype="string")
    for column, kind in COLUMNS.items():
        source = raw[column].astype("string").str.strip().replace("", pd.NA)
        if kind == "str":
            typed[column] = source
            continue
        if kind == "date":
            parsed = pd.to_datetime(source, format="%Y-%m-%d", errors="coerce")
        else:
            parsed = pd.to_numeric(source, errors="coerce")
        bad = source.notna() & parsed.isna()
        if kind == "int":
            whole = parsed.notna() & (parsed % 1 == 0)
            bad |= parsed.notna() & ~whole
            parsed = parsed.where(whole)
        reasons = _append(reasons, bad, f"unparseable {column}")
        typed[column] = parsed.astype(PANDAS_DTYPES[kind])
    return typed, reasons


def validation_reasons(df: pd.DataFrame) -> pd.Series:
    """Business rules. Each failing rule appends its reason, so a row can carry several."""
    reasons = pd.Series("", index=df.index, dtype="string")
    for column in REQUIRED:
        reasons = _append(reasons, df[column].isna(), f"missing {column}")

    # Nulls are allowed (tracking sometimes misses a pitch); a recorded value must be plausible.
    rules = [
        (~df["release_speed"].between(40, 110) & df["release_speed"].notna(), "release_speed outside 40-110 mph"),
        (
            ~df["release_spin_rate"].between(0, 4000) & df["release_spin_rate"].notna(),
            "release_spin_rate outside 0-4000 rpm",
        ),
        (~df["balls"].between(0, 3) & df["balls"].notna(), "balls outside 0-3"),
        (~df["strikes"].between(0, 2) & df["strikes"].notna(), "strikes outside 0-2"),
        (
            df["launch_speed"].notna() & ~df["description"].isin(CONTACT_DESCRIPTIONS).fillna(False),
            "launch_speed on a pitch without bat contact",
        ),
    ]
    for mask, reason in rules:
        reasons = _append(reasons, mask.fillna(False).astype(bool), reason)
    return reasons


def build_silver(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    """Bronze rows -> (valid Silver rows, quarantined rows with `reason`, duplicates dropped)."""
    typed, parse_reasons = enforce_types(raw)

    # Rows without a complete key can't be deduplicated; quarantine them before dedupe.
    key_missing = typed[KEY].isna().any(axis=1)

    # Dedupe on the natural key. keep="last": if Savant ever repeats a pitch, the later line wins.
    keyed = typed[~key_missing]
    duplicate = keyed.duplicated(subset=KEY, keep="last")
    deduped = pd.concat([typed[key_missing], keyed[~duplicate]]).sort_index()

    reasons = validation_reasons(deduped)
    reasons = _combine(parse_reasons.loc[deduped.index], reasons)
    invalid = reasons != ""

    valid = deduped[~invalid].sort_values(KEY).reset_index(drop=True)
    quarantine = deduped[invalid].assign(reason=reasons[invalid]).reset_index(drop=True)
    return valid, quarantine, int(duplicate.sum())


def _append(reasons: pd.Series, mask: pd.Series, reason: str) -> pd.Series:
    """Add `reason` to every row where `mask` is true."""
    flagged = pd.Series(reason, index=reasons.index, dtype="string").where(mask.fillna(False).astype(bool), "")
    return _combine(reasons, flagged)


def _combine(first: pd.Series, second: pd.Series) -> pd.Series:
    """Join two reason columns row by row with '; ', skipping empty ones."""
    joined = ["; ".join(r for r in pair if r) for pair in zip(first.fillna(""), second.fillna(""))]
    return pd.Series(joined, index=first.index, dtype="string")


def to_parquet_bytes(df: pd.DataFrame) -> bytes:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    return buffer.getvalue()


def process_day(client, day: date) -> tuple[int, int, int, Counter] | None:
    body = storage.get_bytes(client, config.BRONZE_BUCKET, storage.partition_key("statcast", day, "statcast.csv"))
    if body is None:
        log.info("Silver %s: no Bronze file (no games that day), skipped", day)
        return None
    # Read everything as text; enforce_types decides what each column becomes.
    raw = pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False, encoding="utf-8-sig")
    valid, quarantine, duplicates = build_silver(raw)

    storage.put_bytes(
        client,
        config.SILVER_BUCKET,
        storage.partition_key("statcast", day, "statcast.parquet"),
        to_parquet_bytes(valid),
        "application/vnd.apache.parquet",
    )
    quarantine_key = storage.partition_key("_quarantine", day, "quarantine.parquet")
    if quarantine.empty:
        storage.delete(client, config.SILVER_BUCKET, quarantine_key)  # drop a stale file from an earlier run
    else:
        storage.put_bytes(
            client, config.SILVER_BUCKET, quarantine_key, to_parquet_bytes(quarantine), "application/vnd.apache.parquet"
        )

    reasons = Counter(r.strip() for value in quarantine["reason"] for r in value.split(";"))
    log.info(
        "Silver %s: bronze=%s valid=%s quarantined=%s duplicates_dropped=%s %s",
        day,
        len(raw),
        len(valid),
        len(quarantine),
        duplicates,
        dict(reasons) or "",
    )
    return len(valid), len(quarantine), duplicates, reasons


def dates_to_process(client, start: date | None, end: date | None) -> list[date]:
    if start and end:
        return date_range(start, end)
    if start or end:
        raise SystemExit("Pass both --start-date and --end-date, or neither")
    manifest = storage.get_json(client, config.BRONZE_BUCKET, "_state/last_extract_run.json")
    if manifest is None:
        raise SystemExit("No extract run found in Bronze; run extract first or pass a date range")
    return [parse_date(d) for d in manifest["dates"]]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-date", type=parse_date)
    parser.add_argument("--end-date", type=parse_date)
    args = parser.parse_args()

    client = storage.s3_client()
    days = dates_to_process(client, args.start_date, args.end_date)
    written: list[str] = []
    totals = Counter()
    reasons = Counter()
    for day in days:
        result = process_day(client, day)
        if result is None:
            continue
        valid, quarantined, duplicates, day_reasons = result
        written.append(day.isoformat())
        totals.update(valid=valid, quarantined=quarantined, duplicates=duplicates)
        reasons.update(day_reasons)

    storage.put_json(
        client,
        config.SILVER_BUCKET,
        "_state/last_transform_run.json",
        {"dates": written, "finished_at": datetime.now(timezone.utc).isoformat()},
    )
    log.info(
        "Silver complete: dates=%s valid=%s quarantined=%s duplicates_dropped=%s reasons=%s",
        len(written),
        totals["valid"],
        totals["quarantined"],
        totals["duplicates"],
        dict(reasons),
    )


if __name__ == "__main__":
    main()
