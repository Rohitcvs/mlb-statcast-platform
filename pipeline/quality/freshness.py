"""Freshness: is the newest data as new as it should be? Season-aware.

Two signals:
    freshness.watermark   Bronze's extract watermark (last game date fully extracted) vs. the game dates on the
                          schedule before today. Counted in GAME DATES, not calendar days, so the All-Star break
                          and off days never look stale.
    freshness.gold_load   dbt source freshness on Gold (max(loaded_at) on fact_pitch, max(updated_at) on
                          dim_game vs. the database clock), thresholds in dbt/models/staging/_sources.yml.

Why season-aware: stale data is only a problem when new data should exist. From October to March there are no
games, so a week-old max(loaded_at) is correct, and a check that fails all winter teaches people to ignore it.
    preseason   on or before the first scheduled game date               -> skip: "preseason, not checked"
    in season   after the first game date, up to GRACE_DAYS after the last -> checked
    offseason   more than GRACE_DAYS after the last scheduled game date    -> skip: "offseason, not checked"
GRACE_DAYS keeps the check on for a few days after the final game, so a missed final run is still caught.

Inside the season, the clock-based dbt check also only runs when games were played in the last
LOAD_EXPECTED_WITHIN_DAYS days: after three days of All-Star break nothing new can be loaded, and the
watermark check (game dates) already covers that period correctly.

Thresholds are service levels, not measurements: the pipeline runs once a day and picks up yesterday's games.
Before the morning run, yesterday is legitimately missing (1 missed game date = normal). One missed run -> warn,
two -> fail. dbt: max(loaded_at) older than 36 h (one missed daily run) warns, 60 h (two) errors.
"""

from datetime import date, timedelta
from pathlib import Path

from pipeline.quality.results import ERROR, FAIL, PASS, SKIP, WARNED, CheckResult

GRACE_DAYS = 3
LOAD_EXPECTED_WITHIN_DAYS = 2
MISSED_DATES_WARN = 2
MISSED_DATES_FAIL = 3
DBT_PROJECT_DIR = Path("/usr/app/dbt")
# Gold tables with a freshness block in _sources.yml (dim_player has none: players don't change daily).
FRESHNESS_TABLES = ("fact_pitch", "dim_game")


def season_state(as_of: date, season_dates: list[date]) -> str:
    if not season_dates or as_of <= season_dates[0]:
        return "preseason"
    if as_of > season_dates[-1] + timedelta(days=GRACE_DAYS):
        return "offseason"
    return "in_season"


def missed_game_dates(watermark: date | None, as_of: date, season_dates: list[date]) -> list[date]:
    """Scheduled game dates before as_of that the extract hasn't reached yet."""
    return [d for d in season_dates if d < as_of and (watermark is None or d > watermark)]


def skipped(check_name: str, subject: str, observed: str, expected: str, details: dict) -> CheckResult:
    layer = "bronze" if check_name == "freshness.watermark" else "gold"
    return CheckResult(check_name, layer, subject, ERROR, SKIP, observed, expected, details)


def all_skipped(state: str, as_of: date, season_dates: list[date]) -> list[CheckResult]:
    first = season_dates[0].isoformat() if season_dates else None
    last = season_dates[-1].isoformat() if season_dates else None
    expected = f"checked from {first} to {GRACE_DAYS} days after {last}"
    details = {"as_of": as_of.isoformat(), "season_first": first, "season_last": last, "state": state}
    subjects = [("freshness.watermark", "statcast")] + [("freshness.gold_load", f"gold.{t}") for t in FRESHNESS_TABLES]
    return [skipped(name, subject, f"{state}, not checked", expected, details) for name, subject in subjects]


def watermark_result(watermark: date | None, as_of: date, season_dates: list[date]) -> CheckResult:
    missed = missed_game_dates(watermark, as_of, season_dates)
    n = len(missed)
    status = FAIL if n >= MISSED_DATES_FAIL else WARNED if n >= MISSED_DATES_WARN else PASS
    return CheckResult(
        "freshness.watermark",
        "bronze",
        "statcast",
        ERROR,
        status,
        f"watermark {watermark}, {n} game date(s) behind" + (f" (oldest {missed[0]})" if missed else ""),
        f"<= 1 game date behind (warn at {MISSED_DATES_WARN}, fail at {MISSED_DATES_FAIL})",
        {"as_of": as_of.isoformat(), "watermark": str(watermark), "missed_dates": [d.isoformat() for d in missed]},
    )


def load_expected(as_of: date, season_dates: list[date]) -> tuple[bool, date | None]:
    """Were games played recently enough that Gold's load timestamps should have moved?"""
    played = [d for d in season_dates if d < as_of]
    latest = played[-1] if played else None
    return latest is not None and latest >= as_of - timedelta(days=LOAD_EXPECTED_WITHIN_DAYS), latest


DBT_STATUS = {"pass": PASS, "warn": WARNED, "error": FAIL, "runtime error": FAIL}


def dbt_source_freshness(project_dir: Path = DBT_PROJECT_DIR) -> list[CheckResult]:
    """Run `dbt source freshness` for the Gold sources and turn each table's verdict into a check result."""
    from dbt.cli.main import dbtRunner  # only in the dbt/dq image; imported here so unit tests don't need dbt

    args = ["source", "freshness", "--select", "source:gold", "--project-dir", str(project_dir)]
    run = dbtRunner().invoke([*args, "--profiles-dir", str(project_dir)])
    if run.result is None:
        return [
            CheckResult("freshness.gold_load", "gold", f"gold.{t}", ERROR, FAIL, f"dbt did not run: {run.exception}")
            for t in FRESHNESS_TABLES
        ]
    results = []
    for r in run.result.results:
        status = str(getattr(r.status, "value", r.status))
        name = r.node.name
        age_h = getattr(r, "age", None)
        criteria = r.node.freshness
        results.append(
            CheckResult(
                "freshness.gold_load",
                "gold",
                f"gold.{name}",
                ERROR,
                DBT_STATUS.get(status, FAIL),
                f"newest load {age_h / 3600:.1f} h old (max {r.node.loaded_at_field} = {r.max_loaded_at})"
                if age_h is not None
                else getattr(r, "message", status),
                f"warn after {criteria.warn_after.count} {criteria.warn_after.period}, "
                f"error after {criteria.error_after.count} {criteria.error_after.period}"
                if criteria
                else None,
                {"dbt_status": status, "snapshotted_at": str(getattr(r, "snapshotted_at", None)), "clock": "database"},
            )
        )
    return results


def check_freshness(
    as_of: date,
    season_dates: list[date],
    watermark: date | None,
    run_dbt=dbt_source_freshness,
    today: date | None = None,
) -> list[CheckResult]:
    """`today` is the real date. When as_of is in the past (a backfill run judged as of its own interval), the
    clock-based dbt check is skipped: it compares load times with the database's clock, which is always now, so it
    can't answer "was Gold fresh as of that day". The watermark check counts game dates and works for any as_of."""
    state = season_state(as_of, season_dates)
    if state != "in_season":
        return all_skipped(state, as_of, season_dates)
    results = [watermark_result(watermark, as_of, season_dates)]
    expected, latest = load_expected(as_of, season_dates)
    if today is not None and as_of < today:
        results.extend(
            skipped(
                "freshness.gold_load",
                f"gold.{t}",
                f"as of {as_of} (a past date): the clock-based check only runs for today; not checked",
                "checked when as_of is today",
                {"as_of": as_of.isoformat(), "today": today.isoformat()},
            )
            for t in FRESHNESS_TABLES
        )
    elif expected:
        results.extend(run_dbt())
    else:
        results.extend(
            skipped(
                "freshness.gold_load",
                f"gold.{t}",
                f"no games since {latest}, so no new loads expected; not checked",
                f"checked when games were played in the last {LOAD_EXPECTED_WITHIN_DAYS} days",
                {"as_of": as_of.isoformat(), "latest_game_date": str(latest)},
            )
            for t in FRESHNESS_TABLES
        )
    return results
