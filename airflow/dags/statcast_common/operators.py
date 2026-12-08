"""PipelineContainer: run one pipeline step in its own Docker container, and report its lineage.

An operator is a template for one kind of work (run a container, run SQL, call an API); a task is an operator
instantiated in a DAG with its arguments. Every step here runs in the project's existing images, the same
ones `docker compose run` uses, so Airflow only orchestrates: it never needs pandas, PyIceberg or dbt
installed, and a step behaves the same under Airflow, under scripts/run_daily.sh, or by hand.

DockerOperator talks to the Docker API through the docker-proxy service (a socket proxy that only exposes the
container and image endpoints), and attaches each container to the Compose network so it reaches RustFS,
PostgreSQL and the Iceberg catalog by name.

Lineage: Airflow's OpenLineage provider asks each operator for its inputs and outputs. DockerOperator can't know
what a container reads, so this subclass declares them and answers through get_openlineage_facets_on_*.
"""

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.openlineage.extractors import OperatorLineage

from statcast_common import settings


class PipelineContainer(DockerOperator):
    def __init__(self, *, image: str, inputs=(), outputs=(), environment=None, mem_limit="1g", **kwargs):
        super().__init__(
            image=image,
            docker_url=settings.DOCKER_URL,
            network_mode=settings.NETWORK,
            environment={**settings.public_env(), **(environment or {})},
            private_environment=settings.private_env(),
            mount_tmp_dir=False,  # no host bind mount: the scheduler's /tmp isn't a path on the Docker host
            auto_remove="force",  # logs are already streamed into the task log
            mem_limit=mem_limit,
            # A readable, unique name per attempt (docker ps, docker stats): <dag>.<task>.<task instance id>
            container_name="{{ ti.dag_id }}.{{ ti.task_id }}.{{ ti.id }}",
            **kwargs,
        )
        self.lineage_inputs = list(inputs)
        self.lineage_outputs = list(outputs)

    def _lineage(self) -> OperatorLineage:
        return OperatorLineage(inputs=self.lineage_inputs, outputs=self.lineage_outputs)

    def get_openlineage_facets_on_start(self) -> OperatorLineage:
        return self._lineage()

    def get_openlineage_facets_on_complete(self, task_instance) -> OperatorLineage:
        return self._lineage()

    def get_openlineage_facets_on_failure(self, task_instance) -> OperatorLineage:
        return self._lineage()
