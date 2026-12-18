"""Data health: is the data on the other pages current and trustworthy?

Everything here is read from tables the pipeline itself writes: ops.pipeline_runs (one row per Airflow run,
written by its record_metrics task), ops.freshness (a view comparing the newest game date with the schedule)
and dq.latest (the latest result of every quality check). Cached for one minute.
"""

import os

import db
import formats
import queries
import streamlit as st

MARQUEZ_URL = os.environ.get("MARQUEZ_URL", "http://localhost:3001")
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://localhost:3000")

st.title("Data health")
links = st.columns(3)
links[0].link_button("Lineage in Marquez", f"{MARQUEZ_URL}/lineage/job/statcast/statcast_daily")
links[1].link_button("Pipeline dashboard in Grafana", f"{GRAFANA_URL}/d/statcast-pipeline")
links[2].button("Refresh now", on_click=db.health.clear, help="Drop the 1-minute cache for this page's queries.")

st.subheader("Last daily run")
last = db.health(queries.LAST_RUN)
if last.empty:
    st.info("ops.pipeline_runs is empty: the statcast_daily DAG hasn't recorded a run yet.")
else:
    run = last.iloc[0]
    ok = run["status"] == "success"
    (st.success if ok else st.error)(
        f"**{run['status']}** · game date {run['game_date']} · {run['run_type']} run `{run['run_id']}` · "
        f"recorded {run['recorded_at']:%Y-%m-%d %H:%M} UTC"
        + ("" if ok else f" · failed tasks: {', '.join(run['failed_tasks'])}")
    )
    c = st.columns(4)
    c[0].metric("Duration", "–" if run["duration_s"] is None else f"{run['duration_s'] / 60:.1f} min")
    c[1].metric("Checks pass / warn / fail", f"{run['checks_pass']} / {run['checks_warn']} / {run['checks_fail']}")
    c[2].metric("Iceberg snapshot", str(run["iceberg_snapshot_id"] or "–"))
    c[3].metric("DAG", run["dag_id"])

st.subheader("Freshness")
fresh = db.health(queries.FRESHNESS)
if not fresh.empty:
    f = fresh.iloc[0]
    stale = int(f["stale_game_dates"] or 0)
    (st.success if stale == 0 else st.warning)(
        f"Newest game date in Gold: **{f['newest_game_date']}** · expected: {f['expected_game_date']} · "
        f"{stale} game date(s) behind · {f['reason']}"
    )
    st.caption("source: ops.freshness (the same view the Grafana freshness alert evaluates)")

st.subheader("Row counts by layer (latest run per game date)")
st.caption(
    "Rows the run loaded for its game date in each layer; marts_rows is the total across all marts "
    "when that run finished."
)
formats.table(db.health(queries.ROWS_BY_LAYER, (14,)))

st.subheader("Quality checks (latest result of each)")
summary = db.health(queries.DQ_SUMMARY)
st.write(" · ".join(f"**{r.status}**: {r.checks}" for r in summary.itertuples()) or "No checks recorded.")
not_passing = db.health(queries.DQ_NOT_PASSING)
if not_passing.empty:
    st.caption("Every check's latest result is pass.")
else:
    formats.table(not_passing)

with st.expander("Recent runs"):
    formats.table(db.health(queries.RUN_HISTORY, (20,)))
