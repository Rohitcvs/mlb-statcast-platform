"""
### statcast_daily: one game date, Bronze -> Iceberg Silver (write-audit-publish) -> Gold -> marts -> quality gate

Each run processes exactly **one game date: its data interval**. The schedule is a cron *data-interval*
timetable at 10:00 UTC: the run that starts on 2026-09-28 at 10:00 covers the interval
[2026-09-27 10:00, 2026-09-28 10:00) and loads game date 2026-09-27 (`data_interval_start`), the day whose
games ended overnight. A rerun or backfill of that run loads the same date again, and every step replaces
the day rather than adding to it, so reruns are idempotent.

```
migrate -> wait_for_final_games -> has_games -> bronze.extract -> silver.transform -> silver.publish
        -> gold.load -> gold.dbt_build -> quality_gate -> collect_states -> record_metrics -> finalize
```

- `wait_for_final_games` is a sensor (it waits until every game of the day is final).
- `has_games` skips the work on off days.
- `quality_gate`, `collect_states`, `record_metrics` and `finalize` run even when an earlier task failed
  (trigger rule `all_done`), and `finalize` fails the run if any task failed.

Demo-only params: `fail_extract_attempts` makes the first N extract attempts fail (to show retries);
`inject_bad_load` cuts a game short before write-audit-publish (to show the audit keeping it off main).
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import (
    DAG,
    DeadlineAlert,
    DeadlineReference,
    Param,
    PokeReturnValue,
    SyncCallback,
    TaskGroup,
    TriggerRule,
    task,
)
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable
from statcast_common import callbacks, lineage, settings
from statcast_common.operators import PipelineContainer
from statcast_common.schedule import SCHEDULE_URL, USER_AGENT, day_status

GAME_DATE = "{{ data_interval_start | ds }}"
AS_OF = "{{ data_interval_end | ds }}"  # the run's "today": freshness is judged as of the end of the interval
SEASON = "{{ data_interval_start.year }}"
DAY_ARGS = ["--start-date", GAME_DATE, "--end-date", GAME_DATE]
FAILED = {"failed", "upstream_failed"}
BOOKKEEPING = {"collect_states", "record_metrics", "finalize"}
# One slot (created by airflow-init): the steps that commit to shared state (Iceberg main, Gold, the dbt schemas)
# never overlap, even when runs do. A backfill has its own --max-active-runs and ignores the DAG's.
WRITES_POOL = "statcast_writes"


def run_states(ti) -> dict[str, str | None]:
    """Every task's state in this DAG run, asked of the API server (tasks can't read the metadata DB)."""
    states = ti.get_task_states(dag_id=ti.dag_id, run_ids=[ti.run_id])
    states = states.get(ti.run_id, states)
    return {task_id: state for task_id, state in states.items()}


with DAG(
    dag_id="statcast_daily",
    description="One game date through Bronze, Iceberg Silver (WAP), Gold, dbt and the quality gate",
    doc_md=__doc__,
    schedule=CronDataIntervalTimetable("0 10 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 3, 25, tz="UTC"),
    catchup=False,  # enabling the DAG runs only the latest interval; history is loaded with `airflow backfill`
    max_active_runs=1,  # days publish to one Iceberg main and share Bronze/Silver state files: one at a time
    params={
        "fail_extract_attempts": Param(0, type="integer", minimum=0, description="DEMO: fail the first N extracts"),
        "inject_bad_load": Param(False, type="boolean", description="DEMO: cut a game short before the audit"),
    },
    default_args={
        "owner": "statcast",
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=45),
        "on_failure_callback": callbacks.on_failure,
        "on_retry_callback": callbacks.on_retry,
        "on_success_callback": callbacks.on_success,
    },
    # Airflow 3's replacement for SLAs (experimental): if a run is still going 2 hours after it was queued,
    # call deadline_missed (a SyncCallback runs on the executor, so no triggerer is needed).
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(hours=2),
        callback=SyncCallback(callbacks.deadline_missed),
    ),
    tags=["statcast", "daily"],
) as dag:
    migrate = PipelineContainer(
        task_id="migrate",
        image=settings.JOBS_IMAGE,
        entrypoint=["python", "-m"],
        command=["pipeline.load.migrate"],
        doc_md="Apply pending SQL migrations (ops.* must exist before callbacks write to it). A no-op normally.",
    )

    @task.sensor(poke_interval=timedelta(minutes=30), timeout=timedelta(hours=12), mode="reschedule")
    def wait_for_final_games(data_interval_start=None) -> PokeReturnValue:
        """Sensor: is every game of the day final? `reschedule` mode frees the worker slot between checks."""
        import requests

        day = data_interval_start.strftime("%Y-%m-%d")
        response = requests.get(SCHEDULE_URL.format(day=day), headers={"User-Agent": USER_AGENT}, timeout=30)
        response.raise_for_status()
        done, played = day_status(response.json())
        return PokeReturnValue(is_done=done, xcom_value=played)

    played = wait_for_final_games()

    has_games = ShortCircuitOperator(
        task_id="has_games",
        python_callable=lambda played: played > 0,
        op_args=[played],
        ignore_downstream_trigger_rules=False,  # skip the work, but still run the all_done tasks
        doc_md="Off day (no games played): skip extract..dbt; the gate and the metrics still run.",
    )

    with TaskGroup("bronze", tooltip="Savant CSV -> Bronze"):
        extract = PipelineContainer(
            task_id="extract",
            image=settings.JOBS_IMAGE,
            entrypoint=["sh", "-c"],
            command=[
                # attempt within this clearing: a cleared or reused run keeps counting try_number, but each
                # clear sets max_tries = try_number + retries, so this restarts at 1
                'if [ "{{ ti.try_number - ti.max_tries + task.retries }}" -le "{{ params.fail_extract_attempts }}" ]; '
                'then echo "INJECTED FAULT: extract attempt {{ ti.try_number - ti.max_tries + task.retries }} '
                'fails (demo)" >&2; exit 1; fi; '
                f"exec python -m pipeline.extract.extract_statcast {' '.join(DAY_ARGS)} --season {SEASON}"
            ],
            retries=3,
            retry_delay=timedelta(seconds=30),
            retry_exponential_backoff=2.0,  # 30 s, 60 s, 120 s between attempts
            max_retry_delay=timedelta(minutes=10),
            inputs=[],
            outputs=[lineage.BRONZE_STATCAST, lineage.BRONZE_SCHEDULE],
        )

    with TaskGroup("silver", tooltip="contract + typing -> staging Parquet -> Iceberg via write-audit-publish"):
        transform = PipelineContainer(
            task_id="transform",
            image=settings.JOBS_IMAGE,
            entrypoint=["python", "-m"],
            command=["pipeline.transform.build_silver", *DAY_ARGS],
            inputs=[lineage.BRONZE_STATCAST],
            outputs=[lineage.SILVER_STAGING, lineage.DQ_CHECK_RESULTS],
        )
        publish = PipelineContainer(
            task_id="publish",
            image=settings.JOBS_IMAGE,
            entrypoint=["python", "-m"],
            command=["pipeline.lakehouse.wap", *DAY_ARGS],
            environment={"WAP_INJECT_TRUNCATE_GAME": "{{ params.inject_bad_load }}"},
            retries=0,  # an audit failure is about the data; retrying would fail the same way
            pool=WRITES_POOL,
            inputs=[lineage.SILVER_STAGING, lineage.BRONZE_SCHEDULE],
            outputs=[lineage.ICEBERG_PITCHES],
            doc_md="Write the day to an audit branch, run the completeness checks, fast-forward main only on pass.",
        )
        transform >> publish

    with TaskGroup("gold", tooltip="Iceberg main -> Gold -> dbt marts"):
        load = PipelineContainer(
            task_id="load",
            image=settings.JOBS_IMAGE,
            entrypoint=["python", "-m"],
            command=["pipeline.load.load_postgres", *DAY_ARGS, "--source", "iceberg"],
            pool=WRITES_POOL,
            inputs=[lineage.ICEBERG_PITCHES, lineage.BRONZE_SCHEDULE],
            outputs=[lineage.GOLD_FACT_PITCH, lineage.GOLD_DIM_GAME, lineage.GOLD_DIM_PLAYER],
        )
        dbt_build = PipelineContainer(
            task_id="dbt_build",
            image=settings.DBT_IMAGE,
            entrypoint=["dbt-ol"],  # dbt plus an OpenLineage event per model, parented to this task's run
            command=["build"],
            pool=WRITES_POOL,
            environment={
                "OPENLINEAGE_URL": settings.OPENLINEAGE_URL,
                "OPENLINEAGE_NAMESPACE": settings.OPENLINEAGE_NAMESPACE,
                "OPENLINEAGE_PARENT_ID": "{{ macros.OpenLineageProviderPlugin.lineage_parent_id(task_instance) }}",
                "OPENLINEAGE_ROOT_PARENT_ID": (
                    "{{ macros.OpenLineageProviderPlugin.lineage_root_parent_id(task_instance) }}"
                ),
            },
        )
        load >> dbt_build

    quality_gate = PipelineContainer(
        task_id="quality_gate",
        image=settings.DBT_IMAGE,
        entrypoint=["python", "-m"],
        # Completeness from opening day through this run's game date: a day missing anywhere before it fails
        # every run until it is backfilled (a backfill of an older day isn't failed by days after it).
        command=["pipeline.quality.run_checks", "all", "--end-date", GAME_DATE, "--as-of", AS_OF, "--season", SEASON],
        trigger_rule=TriggerRule.ALL_DONE,  # runs whatever happened above, like run_daily.sh's final dq all
        # Data failures exit 3 (run_checks.DATA_FAILURE_EXIT) and fail at once; anything else (a crash, an
        # expired API token as on 2026-12-09) gets one retry a minute later.
        fail_fast_exit_codes={3},
        retries=1,
        retry_delay=timedelta(minutes=1),
        inputs=[lineage.GOLD_FACT_PITCH, lineage.GOLD_DIM_GAME, lineage.BRONZE_SCHEDULE],
        outputs=[lineage.DQ_CHECK_RESULTS],
        doc_md="Completeness and volume on Gold through the game date, and freshness; any ERROR fails the task.",
    )

    @task(trigger_rule=TriggerRule.ALL_DONE, retries=0)
    def collect_states(ti=None) -> dict:
        return {t: s for t, s in run_states(ti).items() if t not in BOOKKEEPING}

    states = collect_states()

    record_metrics = PipelineContainer(
        task_id="record_metrics",
        image=settings.JOBS_IMAGE,
        entrypoint=["python", "-m"],
        command=[
            "pipeline.observability.record_run",
            "--dag-id",
            "{{ dag.dag_id }}",
            "--run-id",
            "{{ run_id }}",
            "--run-type",
            "{{ dag_run.run_type }}",
            "--game-date",
            GAME_DATE,
            "--as-of",
            AS_OF,
            "--started-at",
            "{{ dag_run.start_date.isoformat() }}",
            "--task-states",
            "{{ ti.xcom_pull(task_ids='collect_states') | tojson }}",
        ],
        trigger_rule=TriggerRule.ALL_DONE,
        retries=0,
        inputs=[lineage.ICEBERG_PITCHES, lineage.GOLD_FACT_PITCH, lineage.DQ_CHECK_RESULTS],
        outputs=[lineage.OPS_PIPELINE_RUNS],
    )

    @task(trigger_rule=TriggerRule.ALL_DONE, retries=0)
    def finalize(ti=None) -> None:
        """The DAG run's verdict. Airflow judges a run by its last tasks only, so without this a run whose
        extract failed would still end 'success' (its last tasks, the gate and the metrics, succeeded)."""
        failed = sorted(t for t, s in run_states(ti).items() if s in FAILED and t != "finalize")
        if failed:
            raise AirflowFailException(f"tasks failed in this run: {', '.join(failed)}")

    (
        migrate
        >> played
        >> has_games
        >> extract
        >> transform
        >> publish
        >> load
        >> dbt_build
        >> quality_gate
        >> states
        >> record_metrics
        >> finalize()
    )
