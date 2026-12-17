"""Run data-quality checks on Gold and record them in dq.check_results.

    python -m pipeline.quality.run_checks gold               # completeness + volume, whole season loaded so far
    python -m pipeline.quality.run_checks gold --start-date 2026-04-01 --end-date 2026-04-30
    python -m pipeline.quality.run_checks freshness          # season-aware (today); --as-of YYYY-MM-DD to simulate
    python -m pipeline.quality.run_checks dbt-results        # record the last `dbt build` (tests, model contracts)
    python -m pipeline.quality.run_checks all                # the final gate: isolated days + gold + freshness
    python -m pipeline.quality.run_checks gold --season 2025 # another season, against its own schedule

In Compose: docker compose run --rm dq <command> (the dq image has dbt installed for the freshness check).
The contract and schema-drift checks run inside transform, before Silver is built.

`all` is the pipeline's final gate (extract && transform && load && dq all). Transform and load let good days
through and isolate bad ones; `all` re-reports every day the last transform run isolated (from its manifest) as
pipeline.isolated_partition FAIL, next to its own checks. Exit code 1 if any check failed in this run, so the
pipeline run is marked failed and alerts fire even though the good days were loaded.
"""

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path

import psycopg

from pipeline.common import config, storage
from pipeline.common.dates import parse_date
from pipeline.common.schedule import played_games, season_dates
from pipeline.load.migrate import migrate
from pipeline.quality.freshness import DBT_PROJECT_DIR, check_freshness
from pipeline.quality.gold_checks import check_gold, fetch_gold_games
from pipeline.quality.results import ERROR, FAIL, PASS, SKIP, WARN, WARNED, CheckResult, new_run_id, record

log = logging.getLogger("quality")

WATERMARK_KEY = "_state/statcast_watermark.json"
TRANSFORM_MANIFEST_KEY = "_state/last_transform_run.json"


def read_schedule(client, season: int) -> dict:
    body = storage.get_bytes(client, config.BRONZE_BUCKET, f"schedule/season={season}/schedule.json")
    if body is None:
        raise SystemExit(f"No schedule for {season} in Bronze; run extract first")
    return json.loads(body)


def read_watermark(client) -> date | None:
    state = storage.get_json(client, config.BRONZE_BUCKET, WATERMARK_KEY)
    return None if state is None else parse_date(state["last_game_date"])


def isolated_partitions(client) -> list[CheckResult]:
    """Days the last transform run isolated (contract ERROR), with the reason it recorded in the quarantine."""
    manifest = storage.get_json(client, config.SILVER_BUCKET, TRANSFORM_MANIFEST_KEY) or {}
    results = []
    for day in manifest.get("blocked", []):
        violation = storage.get_json(
            client, config.SILVER_BUCKET, f"_quarantine/game_date={day}/contract_violation.json"
        )
        reason = (violation or {}).get("reason", "see dq.check_results")
        results.append(
            CheckResult(
                "pipeline.isolated_partition",
                "silver",
                day,
                ERROR,
                FAIL,
                f"isolated by transform run {str(manifest.get('run_id', '?'))[:8]}: {reason}",
                "every extracted day passes the data contract",
                {"transform_run_id": manifest.get("run_id"), "violation": violation},
            )
        )
    return results


def gold_checks(conn, schedule: dict, season: int, start: date | None, end: date | None) -> list[CheckResult]:
    games = played_games(schedule)
    gold = fetch_gold_games(conn, season)
    if not games:
        return []
    start = start or games[0].official_date
    # Default end: the newest date in Gold. A day that hasn't been loaded yet is a freshness problem,
    # not an incomplete day, so completeness doesn't double-report it.
    end = end or max((g.game_date for g in gold), default=games[0].official_date)
    log.info("Gold checks for %s through %s (%s Gold games)", start, end, len(gold))
    return check_gold(games, gold, start, end)


# Exit code when an ERROR check failed: the DATA is wrong, so retrying won't help (Airflow fails fast on it).
# A crash (database down, bad config) exits 1 like any Python error and may be retried.
DATA_FAILURE_EXIT = 3


def exit_status(results: list[CheckResult]) -> int:
    """DATA_FAILURE_EXIT if any ERROR check failed (WARNs and skips never change it), else 0."""
    return DATA_FAILURE_EXIT if any(r.status == FAIL for r in results) else 0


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
    parser.add_argument("--season", type=int, default=config.SEASON, help="gold: which season to check")
    parser.add_argument("--dbt-target", type=Path, default=DBT_PROJECT_DIR / "target")
    args = parser.parse_args()

    results: list[CheckResult] = []
    with psycopg.connect(config.postgres_conninfo(), autocommit=True) as conn:
        migrate(conn)
        if args.command in ("gold", "freshness", "all"):
            client = storage.s3_client()
            schedule = read_schedule(client, args.season)
            if args.command == "all":
                results += isolated_partitions(client)
            if args.command in ("gold", "all"):
                results += gold_checks(conn, schedule, args.season, args.start_date, args.end_date)
            if args.command in ("freshness", "all"):
                as_of = args.as_of or date.today()
                watermark = read_watermark(client)
                results += check_freshness(as_of, season_dates(schedule), watermark, today=date.today())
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
    sys.exit(exit_status(results))


if __name__ == "__main__":
    main()
