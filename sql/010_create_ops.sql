-- 010: operational metadata for the orchestrated pipeline (Phase 6/8).
--
-- ops.task_events   one row per task attempt that ended (success, failed, up_for_retry), written by Airflow's task
--                   callbacks. ops.task_failures is the failures-only view the alerting reads.
-- ops.pipeline_runs one row per daily DAG run (a rerun adds a row): data metrics per layer, freshness, check
--                   results, duration. Written by the DAG's record_metrics task; Grafana charts it.
-- ops.freshness     the freshness verdict "now", from the newest run: what the Grafana alert evaluates.
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE ops.task_events (
    id            bigserial PRIMARY KEY,
    recorded_at   timestamptz NOT NULL DEFAULT now(),
    dag_id        text        NOT NULL,
    run_id        text        NOT NULL,
    task_id       text        NOT NULL,
    map_index     integer     NOT NULL DEFAULT -1,
    try_number    integer,
    state         text        NOT NULL CHECK (state IN ('success', 'failed', 'up_for_retry')),
    logical_date  timestamptz,
    started_at    timestamptz,
    duration_s    double precision,
    error         text,
    alert_sent    boolean     NOT NULL DEFAULT false
);
CREATE INDEX task_events_run ON ops.task_events (dag_id, run_id);

CREATE VIEW ops.task_failures AS
SELECT id, recorded_at, dag_id, run_id, task_id, try_number, state, logical_date, error, alert_sent
FROM ops.task_events
WHERE state IN ('failed', 'up_for_retry');

CREATE TABLE ops.pipeline_runs (
    id                         bigserial PRIMARY KEY,
    recorded_at                timestamptz NOT NULL DEFAULT now(),
    dag_id                     text        NOT NULL,
    run_id                     text        NOT NULL,
    run_type                   text,
    game_date                  date        NOT NULL,   -- the day this run processes (its data interval)
    as_of                      date        NOT NULL,   -- the run's "today": the end of its data interval
    started_at                 timestamptz,
    duration_s                 double precision,
    status                     text        NOT NULL CHECK (status IN ('success', 'failed')),
    failed_tasks               text[]      NOT NULL DEFAULT '{}',
    bronze_rows                integer,               -- rows for game_date in each layer
    silver_rows                integer,               -- on Iceberg main
    gold_rows                  integer,
    marts_rows                 bigint,                -- all rows in the marts schema
    iceberg_snapshot_id        bigint,
    newest_game_date_silver    date,
    newest_game_date_gold      date,
    expected_game_date         date,                  -- newest scheduled game date before as_of
    freshness_lag_game_dates   integer     NOT NULL,  -- scheduled game dates missing from Silver or Gold
    season_first_game_date     date,
    season_last_game_date      date,
    checks_pass                integer,
    checks_warn                integer,
    checks_fail                integer,
    dq_run_id                  text
);
CREATE INDEX pipeline_runs_recorded ON ops.pipeline_runs (recorded_at DESC);

-- Freshness is judged at the LATEST POINT IN TIME a run has looked at: the run with the newest as_of (the end of
-- its data interval). Backfilling an older date records a run with an older as_of, so it can't hide that the
-- newest interval is missing data; rerunning the newest interval successfully is what clears it.
-- Stale = that run found scheduled game dates missing from Silver or Gold, OR (in season) no run at all was
-- recorded for over 36 hours, which catches a pipeline that stopped running. Out of season a quiet pipeline is
-- correct.
CREATE VIEW ops.freshness AS
WITH latest AS (
    SELECT * FROM ops.pipeline_runs ORDER BY as_of DESC, recorded_at DESC, id DESC LIMIT 1
), last_run AS (
    SELECT max(recorded_at) AS recorded_at FROM ops.pipeline_runs
)
SELECT
    now()                                   AS checked_at,
    last_run.recorded_at                    AS last_run_at,
    latest.as_of,
    latest.expected_game_date,
    least(latest.newest_game_date_silver, latest.newest_game_date_gold) AS newest_game_date,
    latest.freshness_lag_game_dates,
    CASE
        WHEN latest.freshness_lag_game_dates > 0 THEN latest.freshness_lag_game_dates
        WHEN current_date BETWEEN latest.season_first_game_date AND latest.season_last_game_date + 3
             AND now() - last_run.recorded_at > interval '36 hours' THEN 1
        ELSE 0
    END                                     AS stale_game_dates,
    CASE
        WHEN latest.freshness_lag_game_dates > 0
            THEN 'as of ' || latest.as_of || ', ' || latest.freshness_lag_game_dates || ' game date(s) missing'
        WHEN current_date BETWEEN latest.season_first_game_date AND latest.season_last_game_date + 3
             AND now() - last_run.recorded_at > interval '36 hours' THEN 'no pipeline run for more than 36 hours in season'
        ELSE 'fresh'
    END                                     AS reason
FROM latest CROSS JOIN last_run;
