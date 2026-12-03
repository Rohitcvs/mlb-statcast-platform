"""Check results: one shape for every data-quality check, stored in dq.check_results (migration 005).

    severity  what a failure of this check means: "error" (the data is wrong or missing) or "warn" (unusual,
              worth a look). It is a property of the check, fixed in code.
    status    what happened this time: pass, warn, fail, or skip (the check didn't apply, e.g. freshness in
              the offseason). A "warn"-severity check can only pass or warn; an "error"-severity check can
              also fail. Some error checks warn for small problems (a few bad rows) and fail for big ones.

Every run gets a run_id; dq.latest shows the newest result per (check_name, subject), so "what is wrong right
now" is one query, while dq.check_results keeps the full history ("since when has this been failing?").
"""

import json
import logging
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

log = logging.getLogger("quality")

ERROR, WARN = "error", "warn"
PASS, WARNED, FAIL, SKIP = "pass", "warn", "fail", "skip"
LAYERS = ("bronze", "silver", "gold", "dbt")


@dataclass
class CheckResult:
    check_name: str
    layer: str
    subject: str  # what was checked: a game date, a table, a dbt node
    severity: str
    status: str
    observed: str | None = None
    expected: str | None = None
    details: dict = field(default_factory=dict)

    def __post_init__(self):
        if self.layer not in LAYERS:
            raise ValueError(f"unknown layer {self.layer!r}")
        if self.severity not in (ERROR, WARN):
            raise ValueError(f"unknown severity {self.severity!r}")
        if self.status not in (PASS, WARNED, FAIL, SKIP):
            raise ValueError(f"unknown status {self.status!r}")
        if self.severity == WARN and self.status == FAIL:
            raise ValueError(f"{self.check_name}: a warn-severity check can warn but not fail")


def new_run_id() -> str:
    return str(uuid.uuid4())


INSERT = """
INSERT INTO dq.check_results
    (run_id, run_at, check_name, layer, subject, severity, status, observed, expected, details)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def previous_statuses(conn, results: list[CheckResult]) -> dict[tuple[str, str], str]:
    """Latest stored status per (check_name, subject) for these results, read before the new ones are written."""
    if not results:
        return {}
    names = sorted({r.check_name for r in results})
    rows = conn.execute(
        "SELECT check_name, subject, status FROM dq.latest WHERE check_name = ANY(%s)", (names,)
    ).fetchall()
    return {(name, subject): status for name, subject, status in rows}


def write_results(conn, results: list[CheckResult], run_id: str, run_at: datetime | None = None) -> None:
    run_at = run_at or datetime.now(timezone.utc)
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            INSERT,
            [
                (
                    run_id,
                    run_at,
                    r.check_name,
                    r.layer,
                    r.subject,
                    r.severity,
                    r.status,
                    r.observed,
                    r.expected,
                    json.dumps(r.details, default=str),
                )
                for r in results
            ],
        )


SNAPSHOT_UPSERT = """
INSERT INTO dq.schema_snapshots (game_date, schema_hash, contract_version, column_count, columns)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (game_date, schema_hash) DO UPDATE
    SET last_seen_at = now(), contract_version = EXCLUDED.contract_version
"""


def write_schema_snapshot(conn, game_date: str, schema: dict) -> None:
    """Remember the schema seen for a day. Re-reading the same schema only bumps last_seen_at; a different one
    adds a row, so `SELECT ... GROUP BY schema_hash` shows when the export's shape changed."""
    columns = schema["columns"]
    with conn.transaction():
        conn.execute(
            SNAPSHOT_UPSERT,
            (game_date, schema["schema_hash"], schema["contract_version"], len(columns), json.dumps(columns)),
        )


def summarize(results: list[CheckResult]) -> str:
    """One line per check name: how many subjects passed / warned / failed / were skipped."""
    by_check: dict[str, dict[str, int]] = {}
    for r in results:
        counts = by_check.setdefault(r.check_name, {PASS: 0, WARNED: 0, FAIL: 0, SKIP: 0})
        counts[r.status] += 1
    lines = [f"  {'check':<36} {'pass':>5} {'warn':>5} {'fail':>5} {'skip':>5}"]
    for name, c in sorted(by_check.items()):
        lines.append(f"  {name:<36} {c[PASS]:>5} {c[WARNED]:>5} {c[FAIL]:>5} {c[SKIP]:>5}")
    return "\n".join(lines)


def alert_worthy(results: list[CheckResult], previous: dict[tuple[str, str], str]) -> list[CheckResult]:
    """Every failure, plus warnings that are new (the same check/subject wasn't already warning last time).

    Repeating a known warning on every run trains people to ignore alerts, so only the first one is sent.
    """
    return [
        r
        for r in results
        if r.status == FAIL or (r.status == WARNED and previous.get((r.check_name, r.subject)) != WARNED)
    ]


def alert_text(items: list[CheckResult], run_id: str, limit: int = 15) -> str:
    fails = sum(r.status == FAIL for r in items)
    warns = len(items) - fails
    lines = [f"Statcast data quality: {fails} failing, {warns} new warning(s) (run {run_id[:8]})"]
    for r in items[:limit]:
        lines.append(f"- {r.status.upper()} {r.check_name} [{r.subject}]: {r.observed or ''}")
    if len(items) > limit:
        lines.append(f"... and {len(items) - limit} more: SELECT * FROM dq.latest WHERE status IN ('warn', 'fail')")
    return "\n".join(lines)


def send_alert(items: list[CheckResult], run_id: str, session=None, webhook_url: str | None = None) -> bool:
    """Post a summary to Slack if SLACK_WEBHOOK_URL is set; otherwise only log it. Returns True if posted.

    Alerting is optional: a failed post is logged, never raised, so it can't break the pipeline.
    """
    if not items:
        return False
    text = alert_text(items, run_id)
    url = webhook_url if webhook_url is not None else os.getenv("SLACK_WEBHOOK_URL", "")
    if not url:
        log.warning("%s", text)
        return False
    if session is None:
        import requests

        session = requests.Session()
    try:
        response = session.post(url, json={"text": text}, timeout=10)
        response.raise_for_status()
    except Exception as error:  # noqa: BLE001 - alerting must never break the run
        log.error("Slack alert failed (%s); the summary was:\n%s", error, text)
        return False
    log.info("Posted data-quality alert to Slack (%s items)", len(items))
    return True


def record(conn, results: list[CheckResult], run_id: str, session=None) -> None:
    """Write results, log the summary, and alert on failures and new warnings."""
    previous = previous_statuses(conn, results)
    write_results(conn, results, run_id)
    log.info("Data-quality results (run %s):\n%s", run_id, summarize(results))
    send_alert(alert_worthy(results, previous), run_id, session=session)
