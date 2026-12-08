"""The datasets each task reads and writes, named by the OpenLineage naming conventions.

Lineage is the graph of which job read which dataset and wrote which. OpenLineage is the open standard for
reporting it: at the start and end of every run, a job sends a RunEvent (job name, run id, input and output
datasets) to a lineage server; here that is Marquez. A dataset is identified by (namespace, name), and two jobs
connect in the graph only when one's output and the other's input have exactly the same pair, so every
producer must name a dataset the same way:

    object storage   namespace s3://<bucket>                name <path>
    PostgreSQL       namespace postgres://<host>:<port>     name <database>.<schema>.<table>

dbt-ol names its datasets from the dbt profile (postgres://postgres:5432, statcast.gold.fact_pitch), so the Gold
tables below use exactly that form, and the graph runs on from Airflow's load into dbt's models.
"""

from openlineage.client.event_v2 import Dataset

POSTGRES = "postgres://postgres:5432"


def pg(table: str) -> Dataset:
    return Dataset(namespace=POSTGRES, name=f"statcast.{table}")


BRONZE_STATCAST = Dataset(namespace="s3://bronze", name="statcast")
BRONZE_SCHEDULE = Dataset(namespace="s3://bronze", name="schedule")
SILVER_STAGING = Dataset(namespace="s3://silver", name="statcast")
ICEBERG_PITCHES = Dataset(namespace="s3://lakehouse", name="silver/pitches")  # the Iceberg table's location

GOLD_FACT_PITCH = pg("gold.fact_pitch")
GOLD_DIM_GAME = pg("gold.dim_game")
GOLD_DIM_PLAYER = pg("gold.dim_player")
DQ_CHECK_RESULTS = pg("dq.check_results")
OPS_PIPELINE_RUNS = pg("ops.pipeline_runs")
