"""
### lakehouse_maintenance: weekly upkeep of the Iceberg table silver.pitches

```
iceberg.compact -> iceberg.tag_seasons -> iceberg.expire_snapshots -> iceberg.remove_orphans
```

- **compact**: rewrite each month partition that has more than one data file (each daily load adds a file),
  one month at a time to keep Spark's memory low.
- **tag_seasons**: once a season's last game date has passed and main passes the full-season completeness
  audit, tag main `season-YYYY`. Tags are kept indefinitely.
- **expire_snapshots**: drop snapshots older than 7 days (tagged snapshots stay) and failed audit branches
  older than 7 days.
- **remove_orphans**: delete files no snapshot ever referenced, older than 3 days.

Order matters: tagging after compaction makes the tag pin the compacted files, and expiring before the orphan
sweep turns the files that expiry deletes into "known" deletions rather than orphans.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import DAG, TaskGroup
from airflow.timetables.interval import CronDataIntervalTimetable
from statcast_common import callbacks, lineage, settings
from statcast_common.operators import PipelineContainer


def step(task_id: str, *args: str) -> PipelineContainer:
    return PipelineContainer(
        task_id=task_id,
        image=settings.LAKEHOUSE_IMAGE,
        entrypoint=["python", "-m"],
        command=["pipeline.lakehouse.maintenance", *args],
        mem_limit="2g",
        do_xcom_push=True,  # the step's last log line (a JSON summary) becomes its XCom
        inputs=[lineage.ICEBERG_PITCHES],
        outputs=[lineage.ICEBERG_PITCHES],
    )


with DAG(
    dag_id="lakehouse_maintenance",
    description="Weekly Iceberg compaction, season tags, snapshot expiry and orphan cleanup",
    doc_md=__doc__,
    schedule=CronDataIntervalTimetable("0 6 * * 1", timezone="UTC"),  # Mondays 06:00 UTC, before the daily run
    start_date=pendulum.datetime(2026, 3, 23, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "statcast",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=1),
        "on_failure_callback": callbacks.on_failure,
        "on_retry_callback": callbacks.on_retry,
        "on_success_callback": callbacks.on_success,
    },
    tags=["statcast", "lakehouse", "maintenance"],
) as dag:
    with TaskGroup("iceberg"):
        compact = step("compact", "compact")
        tag_seasons = step("tag_seasons", "tag-seasons", "--as-of", "{{ data_interval_end | ds }}")
        expire = step("expire_snapshots", "expire")
        orphans = step("remove_orphans", "orphans")
        compact >> tag_seasons >> expire >> orphans
