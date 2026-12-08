"""Task callbacks: record every task attempt's outcome in ops.task_events, and alert on failures.

A callback is a function Airflow calls when something happens to a task (success, failure, retry) or a DAG
run (a missed deadline). It runs after the task's own work, in the task's process, and must never raise:
a broken alert channel must not change the task's outcome. So every function here catches and logs.

- on_failure  -> ops.task_events (state failed) + a JSON POST to ALERT_WEBHOOK_URL if it is set
- on_retry    -> ops.task_events (state up_for_retry): a retried failure is still worth seeing
- on_success  -> ops.task_events (state success): the metrics task and Grafana read run history from here
- deadline_missed -> webhook: the run is still going 2 hours after it was queued

The table is in the project database (connection id statcast_db, from AIRFLOW_CONN_STATCAST_DB), not in
Airflow's metadata database, which tasks in Airflow 3 may not touch directly.
"""

import logging
import os
from datetime import datetime, timezone

log = logging.getLogger(__name__)

INSERT = """
INSERT INTO ops.task_events
    (dag_id, run_id, task_id, map_index, try_number, state, logical_date, started_at, duration_s, error, alert_sent)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def event_row(context: dict, state: str, alert_sent: bool = False) -> tuple:
    ti = context["ti"]
    dag_run = context.get("dag_run")
    started = getattr(ti, "start_date", None)
    duration = (datetime.now(timezone.utc) - started).total_seconds() if started else None
    error = context.get("exception")
    return (
        ti.dag_id,
        ti.run_id,
        ti.task_id,
        getattr(ti, "map_index", -1) if getattr(ti, "map_index", None) is not None else -1,
        getattr(ti, "try_number", None),
        state,
        getattr(dag_run, "logical_date", None),
        started,
        duration,
        f"{type(error).__name__}: {error}"[:2000] if error else None,
        alert_sent,
    )


def alert_payload(context: dict, kind: str) -> dict:
    ti = context["ti"]
    error = context.get("exception")
    return {
        "source": "airflow",
        "kind": kind,
        "dag_id": ti.dag_id,
        "run_id": ti.run_id,
        "task_id": ti.task_id,
        "try_number": getattr(ti, "try_number", None),
        "error": f"{type(error).__name__}: {error}"[:500] if error else None,
        "at": datetime.now(timezone.utc).isoformat(),
    }


def post_webhook(payload: dict, url: str | None = None) -> bool:
    """POST the alert as JSON. The URL comes only from the environment (.env); no URL means no alert."""
    url = url if url is not None else os.environ.get("ALERT_WEBHOOK_URL", "")
    if not url:
        return False
    try:
        import requests

        requests.post(url, json=payload, timeout=5).raise_for_status()
        return True
    except Exception as exc:  # noqa: BLE001 - an unreachable webhook must not fail the task
        log.warning("alert webhook failed: %s", exc)
        return False


def record(context: dict, state: str, alert_sent: bool = False) -> None:
    try:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        # A plain DB-API connection, not hook.run(): run() reports each statement to OpenLineage as a SQL job,
        # which would add a bookkeeping job per task to the lineage graph.
        conn = PostgresHook(postgres_conn_id="statcast_db").get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(INSERT, event_row(context, state, alert_sent))
            conn.commit()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        log.warning("could not record %s for %s: %s", state, context["ti"].task_id, exc)


def on_failure(context: dict) -> None:
    sent = post_webhook(alert_payload(context, "task_failed"))
    record(context, "failed", alert_sent=sent)


def on_retry(context: dict) -> None:
    record(context, "up_for_retry")


def on_success(context: dict) -> None:
    record(context, "success")


def deadline_missed(**kwargs) -> None:
    """Deadline Alert callback: the DAG run hasn't finished within its deadline.

    Airflow 3.4 passes a small JSON context, not a task context: context["dag_run"] is the REST API's DAG run
    as a dict, and context["deadline"] holds the deadline's id and time.
    """
    context = kwargs.get("context") or {}
    dag_run = context.get("dag_run") or {}
    deadline = context.get("deadline") or {}
    post_webhook(
        {
            "source": "airflow",
            "kind": "deadline_missed",
            "dag_id": dag_run.get("dag_id"),
            "run_id": dag_run.get("dag_run_id") or dag_run.get("run_id"),
            "queued_at": dag_run.get("queued_at"),
            "deadline_time": str(deadline.get("deadline_time")) if deadline.get("deadline_time") else None,
            "at": datetime.now(timezone.utc).isoformat(),
        }
    )
