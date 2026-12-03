"""Extract: MLB schedule + one Baseball Savant CSV per game date -> Bronze (raw, unchanged).

    python -m pipeline.extract.extract_statcast                                  # incremental (watermark + lookback)
    python -m pipeline.extract.extract_statcast --start-date 2026-03-25 --end-date 2026-03-31   # backfill

Bronze layout (Hive-style partitions):
    s3://bronze/schedule/season=2026/schedule.json
    s3://bronze/statcast/game_date=2026-03-26/statcast.csv
    s3://bronze/_state/statcast_watermark.json      last game_date extracted by a fully successful run
    s3://bronze/_state/last_extract_run.json        dates the last run wrote (transform's default input)
"""

import argparse
import csv
import io
import logging
from datetime import date, datetime, timezone
from urllib.parse import urlencode

from pipeline.common import config, storage
from pipeline.common.dates import date_range, incremental_window, next_watermark, parse_date
from pipeline.common.http import Pacer, get, polite_session
from pipeline.common.schedule import SCHEDULE_URL, game_dates

log = logging.getLogger("extract")

SAVANT_CSV_URL = "https://baseballsavant.mlb.com/statcast_search/csv"
# Savant silently truncates a search at 25,000 rows (verified: a 12-day request returned exactly 25,000 rows
# and dropped the oldest five days). A real day is ~4,800 pitches, so hitting the cap means something is wrong.
SAVANT_ROW_CAP = 25_000
SAVANT_SECONDS_BETWEEN_REQUESTS = 2.5
REQUIRED_HEADERS = {"game_pk", "game_date", "at_bat_number", "pitch_number", "pitcher", "batter"}

WATERMARK_KEY = "_state/statcast_watermark.json"
RUN_MANIFEST_KEY = "_state/last_extract_run.json"


def savant_csv_url(day: date, season: int) -> str:
    """Statcast search CSV for every regular-season pitch thrown on one date."""
    params = {
        "all": "true",
        "type": "details",  # one row per pitch, not aggregated per player
        "player_type": "pitcher",
        "hfGT": "R|",  # game type: regular season
        "hfSea": f"{season}|",
        "game_date_gt": day.isoformat(),  # gt/lt are inclusive, so the same date on both sides = one day
        "game_date_lt": day.isoformat(),
    }
    return f"{SAVANT_CSV_URL}?{urlencode(params)}"


def validate_day_csv(body: bytes, day: date) -> int:
    """Check a Savant response really is the pitch CSV for `day`; return its row count.

    Savant can answer HTTP 200 with an HTML error page or an empty body, so a status code alone isn't proof.
    """
    text = body.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    missing = REQUIRED_HEADERS - set(reader.fieldnames or [])
    if missing:
        raise ValueError(f"{day}: response is not a Statcast pitch CSV (missing columns {sorted(missing)})")
    rows = 0
    for row in reader:
        rows += 1
        if row["game_date"] != day.isoformat():
            raise ValueError(f"{day}: response contains a row for {row['game_date']}")
    if rows >= SAVANT_ROW_CAP:
        raise ValueError(f"{day}: {rows} rows hit Savant's {SAVANT_ROW_CAP}-row cap; the export was truncated")
    return rows


def read_watermark(client) -> date | None:
    state = storage.get_json(client, config.BRONZE_BUCKET, WATERMARK_KEY)
    return None if state is None else parse_date(state["last_game_date"])


def write_watermark(client, watermark: date) -> None:
    storage.put_json(
        client,
        config.BRONZE_BUCKET,
        WATERMARK_KEY,
        {"last_game_date": watermark.isoformat(), "updated_at": datetime.now(timezone.utc).isoformat()},
    )


def fetch_schedule(session, client, season: int) -> dict:
    response = get(session, SCHEDULE_URL.format(season=season))
    storage.put_bytes(
        client, config.BRONZE_BUCKET, f"schedule/season={season}/schedule.json", response.content, "application/json"
    )
    return response.json()


def run(client, session, season: int, start: date | None, end: date | None, today: date, pacer: Pacer) -> list[date]:
    schedule = fetch_schedule(session, client, season)
    played = game_dates(schedule)
    if not played:
        raise RuntimeError(f"The MLB schedule lists no played regular-season games for {season}")

    watermark = read_watermark(client)
    if start is None and end is None:
        start, end = incremental_window(watermark, played[0], today)
        log.info("Incremental run: watermark=%s, re-reading %s through %s", watermark, start, end)
    else:
        start, end = start or played[0], end or played[-1]
        log.info("Backfill run: %s through %s (watermark=%s)", start, end, watermark)

    wanted = set(date_range(start, end)) if start <= end else set()
    days = [d for d in played if d in wanted]
    log.info("%s of %s calendar days had regular-season games", len(days), len(wanted))

    # Any exception below aborts the run before the watermark is touched, so the next run retries everything.
    total = 0
    for day in days:
        response = get(session, savant_csv_url(day, season), pacer=pacer)
        rows = validate_day_csv(response.content, day)
        if rows == 0:
            raise ValueError(f"{day}: the schedule shows games but Savant returned no pitches (data not published?)")
        key = storage.partition_key("statcast", day, "statcast.csv")
        storage.put_bytes(client, config.BRONZE_BUCKET, key, response.content, "text/csv")
        total += rows
        log.info("Bronze %s: %s pitches -> s3://%s/%s", day, rows, config.BRONZE_BUCKET, key)

    new_watermark = next_watermark(watermark, days)
    if new_watermark is not None:
        write_watermark(client, new_watermark)
    storage.put_json(
        client,
        config.BRONZE_BUCKET,
        RUN_MANIFEST_KEY,
        {"dates": [d.isoformat() for d in days], "finished_at": datetime.now(timezone.utc).isoformat()},
    )
    log.info("Extracted %s pitches over %s dates; watermark %s -> %s", total, len(days), watermark, new_watermark)
    return days


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start-date", type=parse_date, help="backfill start (YYYY-MM-DD); omit for incremental")
    parser.add_argument("--end-date", type=parse_date, help="backfill end, inclusive (YYYY-MM-DD)")
    parser.add_argument("--season", type=int, default=config.SEASON)
    args = parser.parse_args()

    run(
        client=storage.s3_client(),
        session=polite_session(),
        season=args.season,
        start=args.start_date,
        end=args.end_date,
        today=date.today(),
        pacer=Pacer(SAVANT_SECONDS_BETWEEN_REQUESTS),
    )


if __name__ == "__main__":
    main()
