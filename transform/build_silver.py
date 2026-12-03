"""Transform: Bronze CSV -> typed, deduplicated, validated Silver Parquet (+ quarantine).

Data-quality rules, thresholds and severities are configured in transform/quality_rules.py.

    python transform/build_silver.py                                    # dates from the last extract run
    python transform/build_silver.py --start-date 2026-03-25 --end-date 2026-03-31

Silver layout:
    s3://silver/statcast/game_date=YYYY-MM-DD/statcast.parquet       kept rows + `qc_flags` (WARN rules), one per day
    s3://silver/_quarantine/game_date=YYYY-MM-DD/quarantine.parquet  rejected rows + `reason` (ERROR rules)
    s3://silver/_state/last_transform_run.json                       dates written (load's default input)

Each day's files are fully rewritten on every run, so reruns are idempotent.
"""

import argparse
import io
import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

import numpy as np
import pandas as pd
import pyarrow as pa

from common import config, storage
from common.dates import date_range, parse_date
from transform.quality_rules import ERROR, NATURAL_KEY, RULES, WARN, rule_name, severity, violations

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
    "bat_score": "int",  # batting team's score before the pitch
    "post_bat_score": "int",  # batting team's score after the play on this pitch (runs = post - pre)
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
KEY = NATURAL_KEY

# Nullable dtypes: a missing exit velocity stays <NA> instead of turning an int column into floats.
PANDAS_DTYPES = {"int": "Int64", "float": "Float64", "str": "string", "date": pd.ArrowDtype(pa.date32())}


@dataclass
class SilverDay:
    valid: pd.DataFrame  # kept rows, with qc_flags (WARN rule names, possibly empty)
    quarantine: pd.DataFrame  # rejected rows, with reason (ERROR rules) and qc_flags
    duplicates: int  # rows dropped by natural-key dedupe
    errors: Counter = field(default_factory=Counter)  # quarantined rows per ERROR rule
    warnings: Counter = field(default_factory=Counter)  # kept rows per WARN rule


def enforce_types(raw: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, pd.Series]]:
    """Cast the curated columns. Returns (typed frame, {"unparseable_value(column)": mask of rows that failed}).

    Values that can't be parsed are NOT silently turned into nulls: the row is flagged so it gets quarantined.
    """
    missing = [c for c in COLUMNS if c not in raw.columns]
    if missing:
        raise ValueError(f"Bronze CSV is missing curated columns: {missing}")

    typed = pd.DataFrame(index=raw.index)
    failures: dict[str, pd.Series] = {}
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
        failures[f"unparseable_value({column})"] = bad.fillna(False).astype(bool)
        typed[column] = parsed.astype(PANDAS_DTYPES[kind])
    return typed, failures


def build_silver(raw: pd.DataFrame) -> SilverDay:
    """Bronze rows -> typed, deduplicated rows split by the rules in quality_rules.py."""
    typed, parse_failures = enforce_types(raw)

    # Rows without a complete key can't be deduplicated; they are kept aside and quarantined by the rules below.
    key_missing = typed[KEY].isna().any(axis=1)

    # Dedupe on the natural key. keep="last": if Savant ever repeats a pitch, the later line wins.
    keyed = typed[~key_missing]
    duplicate = keyed.duplicated(subset=KEY, keep="last")
    deduped = pd.concat([typed[key_missing], keyed[~duplicate]]).sort_index()

    masks = {name: mask.loc[deduped.index] for name, mask in parse_failures.items()}
    masks.update(violations(deduped))
    error_entries = [name for name in masks if severity(name) == ERROR]
    warn_entries = [name for name in masks if severity(name) == WARN]
    reasons = _labels(masks, error_entries, deduped.index)
    flags = _labels(masks, warn_entries, deduped.index)

    invalid = pd.Series([bool(r) for r in reasons], index=deduped.index)
    out = deduped.assign(qc_flags=flags)
    valid = out[~invalid].sort_values(KEY).reset_index(drop=True)
    quarantine = out[invalid].assign(reason=["; ".join(r) for r in reasons[invalid]]).reset_index(drop=True)

    return SilverDay(
        valid=valid,
        quarantine=quarantine,
        duplicates=int(duplicate.sum()),
        errors=Counter(rule_name(e) for r in reasons[invalid] for e in r),
        warnings=Counter(w for f in valid["qc_flags"] for w in f),
    )


def _labels(masks: dict[str, pd.Series], names: list[str], index: pd.Index) -> pd.Series:
    """Per row, the list of rule names (from `names`) whose mask is true."""
    if not names:
        return pd.Series([[] for _ in index], index=index, dtype=object)
    matrix = np.column_stack([masks[n].to_numpy(dtype=bool) for n in names])
    labels = np.array(names, dtype=object)
    return pd.Series([list(labels[row]) for row in matrix], index=index, dtype=object)


def to_parquet_bytes(df: pd.DataFrame) -> bytes:
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    return buffer.getvalue()


def process_day(client, day: date) -> SilverDay | None:
    body = storage.get_bytes(client, config.BRONZE_BUCKET, storage.partition_key("statcast", day, "statcast.csv"))
    if body is None:
        log.info("Silver %s: no Bronze file (no games that day), skipped", day)
        return None
    # Read everything as text; enforce_types decides what each column becomes.
    raw = pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False, encoding="utf-8-sig")
    result = build_silver(raw)

    storage.put_bytes(
        client,
        config.SILVER_BUCKET,
        storage.partition_key("statcast", day, "statcast.parquet"),
        to_parquet_bytes(result.valid),
        "application/vnd.apache.parquet",
    )
    quarantine_key = storage.partition_key("_quarantine", day, "quarantine.parquet")
    if result.quarantine.empty:
        storage.delete(client, config.SILVER_BUCKET, quarantine_key)  # drop a stale file from an earlier run
    else:
        storage.put_bytes(
            client,
            config.SILVER_BUCKET,
            quarantine_key,
            to_parquet_bytes(result.quarantine),
            "application/vnd.apache.parquet",
        )

    log.info(
        "Silver %s: bronze=%s valid=%s quarantined=%s duplicates_dropped=%s errors=%s warnings=%s",
        day,
        len(raw),
        len(result.valid),
        len(result.quarantine),
        result.duplicates,
        dict(result.errors),
        dict(result.warnings),
    )
    return result


def summary(totals: Counter, errors: Counter, warnings: Counter) -> str:
    """Run summary: every rule from the config, so a zero count is visible too."""
    lines = [
        f"Silver run summary: dates={totals['dates']} bronze={totals['bronze']} valid={totals['valid']} "
        f"quarantined={totals['quarantined']} duplicates_dropped={totals['duplicates']}",
        f"  {'severity':<8} {'rule':<30} {'rows':>8}",
    ]
    for name, rule in RULES.items():
        count = (errors if rule["severity"] == ERROR else warnings)[name]
        lines.append(f"  {rule['severity'].upper():<8} {name:<30} {count:>8}")
    return "\n".join(lines)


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
    totals, errors, warnings = Counter(), Counter(), Counter()
    for day in days:
        result = process_day(client, day)
        if result is None:
            continue
        written.append(day.isoformat())
        totals.update(
            dates=1,
            bronze=len(result.valid) + len(result.quarantine) + result.duplicates,
            valid=len(result.valid),
            quarantined=len(result.quarantine),
            duplicates=result.duplicates,
        )
        errors.update(result.errors)
        warnings.update(result.warnings)

    storage.put_json(
        client,
        config.SILVER_BUCKET,
        "_state/last_transform_run.json",
        {"dates": written, "finished_at": datetime.now(timezone.utc).isoformat()},
    )
    log.info("%s", summary(totals, errors, warnings))


if __name__ == "__main__":
    main()
