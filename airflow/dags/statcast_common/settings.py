"""Where the pipeline's containers run and what they are told, from the Airflow containers' environment.

Airflow passes settings to each task container through two channels:
- environment          visible in the task's rendered template in the UI (endpoints, names);
- private_environment  never rendered or logged (keys, passwords).
"""

import os

DOCKER_URL = os.environ.get("STATCAST_DOCKER_URL", "tcp://docker-proxy:2375")
NETWORK = os.environ.get("STATCAST_DOCKER_NETWORK", "mlb-statcast-platform_default")

JOBS_IMAGE = os.environ.get("STATCAST_JOBS_IMAGE", "mlb-statcast-jobs:0.6.0")
LAKEHOUSE_IMAGE = os.environ.get("STATCAST_LAKEHOUSE_IMAGE", "mlb-statcast-lakehouse:0.6.0")
DBT_IMAGE = os.environ.get("STATCAST_DBT_IMAGE", "mlb-statcast-dbt:0.6.0")

_PUBLIC = ("S3_ENDPOINT", "AWS_REGION", "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB", "ICEBERG_REST_URI")
_PRIVATE = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "POSTGRES_USER", "POSTGRES_PASSWORD")


def _forward(names: tuple[str, ...]) -> dict[str, str]:
    """STATCAST_<NAME> in the Airflow container -> <NAME> in the task container (unset ones are left out)."""
    return {n: os.environ[f"STATCAST_{n}"] for n in names if f"STATCAST_{n}" in os.environ}


def public_env() -> dict[str, str]:
    return _forward(_PUBLIC)


def private_env() -> dict[str, str]:
    return _forward(_PRIVATE)


# OpenLineage for dbt-ol inside the dbt container (Airflow's own events are configured in docker-compose.yml).
OPENLINEAGE_URL = os.environ.get("STATCAST_OPENLINEAGE_URL", "")
OPENLINEAGE_NAMESPACE = os.environ.get("AIRFLOW__OPENLINEAGE__NAMESPACE", "statcast")
