"""Run data-quality checks on Gold and record them in dq.check_results.

    python quality/run_checks.py gold                     # completeness + volume, whole season loaded so far
    python quality/run_checks.py gold --start-date 2026-04-01 --end-date 2026-04-30
    python quality/run_checks.py freshness                # season-aware (today); --as-of YYYY-MM-DD to simulate
    python quality/run_checks.py dbt-results              # record the last `dbt build` (tests, model contracts)
    python quality/run_checks.py all                      # gold + freshness

In Compose: docker compose run --rm dq <command> (the dq image has dbt installed for the freshness check).
The contract and schema-drift checks run inside transform, before Silver is built.
Exit code 1 if any check failed (status fail), so a scheduler can stop downstream work or page someone.
"""

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path

import psycopg

from common import config, storage
from common.dates import parse_date
from common.schedule import played_games, season_dates
from load.migrate import migrate
from quality.freshness import DBT_PROJECT_DIR, check_freshness
from quality.gold_checks import check_gold, fetch_gold_games
from quality.results import ERROR, FAIL, PASS, SKIP, WARN, WARNED, CheckResult, new_run_id, record

log = logging.getLogger("quality")

WATERMARK_KEY = "_state/statcast_watermark.json"


def read_schedule(client, season: int) -> dict:
    body = storage.get_bytes(client, config.BRONZE_BUCKET, f"schedule/season={season}/schedule.json")
    if body is None:
        raise SystemExit(f"No schedule for {season} in Bronze; run extract first")
    return json.loads(body)


def read_watermark(client) -> date | None:
    state = storage.get_json(client, config.BRONZE_BUCKET, WATERMARK_KEY)
    return None if state is None else parse_date(state["last_game_date"])


def gold_checks(conn, schedule: dict, start: date | None, end: date | None) -> list[CheckResult]:
    games = played_games(schedule)
    gold = fetch_gold_games(conn)
    if not games:
        return []
    start = start or games[0].official_date
    # Default end: the newest date in Gold. A day that hasn't been loaded yet is a freshness problem,
    # not an incomplete day, so completeness doesn't double-report it.
    end = end or max((g.game_date for g in gold), default=games[0].official_date)
    log.info("Gold checks for %s through %s (%s Gold games)", start, end, len(gold))
    return check_gold(games, gold, start, end)


DBT_STATUS = {"pass": PASS, "success": PASS, "warn": WARNED, "fail": FAIL, "error": FAIL, "skipped": SKIP}


def dbt_results(target: Path) -> list[CheckResult]:
    """Turn the last dbt invocation's run_results.json into check results (tests and models).

    Model contract violations surface here too: dbt refuses to build a contracted model whose columns or types
    differ from its YAML, and the model's status is 'error'.
    """
    run = json.loads((target / "run_results.json").read_text(encoding="utf-8"))
    nodes = json.loads((target / "manifest.json").read_text(encoding="utf-8"))["nodes"]
    results = []
    for r in run["results"]:
        node = nodes.get(r["unique_id"], {})
        kind = node.get("resource_type", r["unique_id"].split(".")[0])
        if kind not in ("test", "model"):
            continue
        severity = str(node.get("config", {}).get("severity", "error")).lower() if kind == "test" else ERROR
        status = DBT_STATUS.get(r["status"], FAIL)
        if severity == WARN and status == FAIL:
            status = WARNED
        failures = r.get("failures")
        results.append(
            CheckResult(
                f"dbt.{kind}",
                "dbt",
                node.get("name", r["unique_id"]),
                ERROR if severity == ERROR else WARN,
                status,
                f"{failures} failing rows" if kind == "test" and failures is not None else r["status"],
                "0 failing rows" if kind == "test" else "builds, contract honoured",
                {"unique_id": r["unique_id"], "message": r.get("message"), "dbt_status": r["status"]},
            )
        )
    return results


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["gold", "freshness", "dbt-results", "all"])
    parser.add_argument("--start-date", type=parse_date)
    parser.add_argument("--end-date", type=parse_date)
    parser.add_argument("--as-of", type=parse_date, help="freshness: pretend today is this date (simulation)")
    parser.add_argument("--season", type=int, default=config.SEASON)
    parser.add_argument("--dbt-target", type=Path, default=DBT_PROJECT_DIR / "target")
    args = parser.parse_args()

    results: list[CheckResult] = []
    with psycopg.connect(config.postgres_conninfo(), autocommit=True) as conn:
        migrate(conn)
        if args.command in ("gold", "freshness", "all"):
            client = storage.s3_client()
            schedule = read_schedule(client, args.season)
            if args.command in ("gold", "all"):
                results += gold_checks(conn, schedule, args.start_date, args.end_date)
            if args.command in ("freshness", "all"):
                as_of = args.as_of or date.today()
                results += check_freshness(as_of, season_dates(schedule), read_watermark(client))
        if args.command == "dbt-results":
            results += dbt_results(args.dbt_target)
        record(conn, results, new_run_id())

    for r in results:
        if r.status in (WARNED, FAIL):
            log.log(
                logging.ERROR if r.status == FAIL else logging.WARNING,
                "%s %s [%s]: %s",
                r.status.upper(),
                r.check_name,
                r.subject,
                r.observed,
            )
    if any(r.status == FAIL for r in results):
        sys.exit(1)


if __name__ == "__main__":
    main()
