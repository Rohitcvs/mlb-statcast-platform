"""DAG integrity: every DAG file imports, the graph has no cycles, and the tasks and rules we rely on are there.

Runs only where Airflow is installed (the CI `airflow` job installs apache-airflow 3.4.0 with its constraints);
elsewhere the module is skipped. Nothing here needs a scheduler, a database or Docker: the DagBag parses the files
exactly as the dag-processor would, and the assertions read the parsed DAG objects.
"""

import sys
from pathlib import Path

import pytest

# Not just "airflow": this repo's airflow/ folder would import as a namespace package without Airflow installed.
DagBag = pytest.importorskip("airflow.dag_processing.dagbag").DagBag

DAGS = Path(__file__).resolve().parent.parent / "airflow" / "dags"


@pytest.fixture(scope="module")
def dagbag():
    sys.path.insert(0, str(DAGS))  # the dag-processor puts the DAGs folder on sys.path (statcast_common)
    try:
        yield DagBag(dag_folder=str(DAGS))  # examples are off: AIRFLOW__CORE__LOAD_EXAMPLES=false
    finally:
        sys.path.remove(str(DAGS))


def test_every_dag_file_imports(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == {"statcast_daily", "lakehouse_maintenance"}


@pytest.mark.parametrize("dag_id", ["statcast_daily", "lakehouse_maintenance"])
def test_no_cycles(dagbag, dag_id):
    dagbag.dags[dag_id].check_cycle()  # raises on a cycle


DAILY_ORDER = [
    "migrate",
    "wait_for_final_games",
    "has_games",
    "bronze.extract",
    "silver.transform",
    "silver.publish",
    "gold.load",
    "gold.dbt_build",
    "quality_gate",
    "collect_states",
    "record_metrics",
    "finalize",
]


def test_daily_dag_is_the_expected_chain(dagbag):
    dag = dagbag.dags["statcast_daily"]
    assert set(dag.task_ids) == set(DAILY_ORDER)
    for upstream, downstream in zip(DAILY_ORDER, DAILY_ORDER[1:]):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_daily_dag_runs_one_interval_at_a_time_without_catchup(dagbag):
    dag = dagbag.dags["statcast_daily"]
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"  # a data interval, not a bare trigger


def test_gate_metrics_and_verdict_run_whatever_happened_upstream(dagbag):
    dag = dagbag.dags["statcast_daily"]
    for task_id in ("quality_gate", "collect_states", "record_metrics", "finalize"):
        assert dag.get_task(task_id).trigger_rule == "all_done", task_id
    for task_id in ("bronze.extract", "silver.publish", "gold.load"):
        assert dag.get_task(task_id).trigger_rule == "all_success", task_id


def test_extract_retries_with_backoff_and_the_audit_does_not_retry(dagbag):
    dag = dagbag.dags["statcast_daily"]
    extract = dag.get_task("bronze.extract")
    assert extract.retries == 3
    assert extract.retry_exponential_backoff
    assert extract.max_retry_delay is not None
    assert dag.get_task("silver.publish").retries == 0


def test_shared_state_writers_share_a_one_slot_pool(dagbag):
    dag = dagbag.dags["statcast_daily"]
    for task_id in ("silver.publish", "gold.load", "gold.dbt_build"):
        assert dag.get_task(task_id).pool == "statcast_writes", task_id


def test_every_task_has_the_failure_callback(dagbag):
    for dag_id in ("statcast_daily", "lakehouse_maintenance"):
        for t in dagbag.dags[dag_id].tasks:
            callbacks = t.on_failure_callback
            callbacks = callbacks if isinstance(callbacks, list) else [callbacks]
            assert any(getattr(cb, "__name__", "") == "on_failure" for cb in callbacks), (dag_id, t.task_id)


def test_every_step_processes_exactly_the_runs_game_date(dagbag):
    dag = dagbag.dags["statcast_daily"]
    day = "{{ data_interval_start | ds }}"
    for task_id in ("silver.transform", "silver.publish", "gold.load"):
        command = dag.get_task(task_id).command
        assert command[command.index("--start-date") + 1] == day, task_id
        assert command[command.index("--end-date") + 1] == day, task_id
    assert day in dag.get_task("bronze.extract").command[0]
    assert "--source" in dag.get_task("gold.load").command
    gate = dag.get_task("quality_gate").command
    assert gate[gate.index("--end-date") + 1] == day  # completeness through the run's own day


def test_maintenance_dag_order(dagbag):
    dag = dagbag.dags["lakehouse_maintenance"]
    order = ["iceberg.compact", "iceberg.tag_seasons", "iceberg.expire_snapshots", "iceberg.remove_orphans"]
    assert set(dag.task_ids) == set(order)
    for upstream, downstream in zip(order, order[1:]):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}
    assert dag.catchup is False


# ------------------------------------------------------------------ the gate: fail fast on data, retry infrastructure


def test_the_gate_fails_fast_on_data_and_retries_anything_else_once(dagbag):
    gate = dagbag.dags["statcast_daily"].get_task("quality_gate")
    assert gate.fail_fast_exit_codes == {3}  # run_checks.DATA_FAILURE_EXIT
    assert gate.retries == 1
    assert gate.retry_delay.total_seconds() <= 120


def _container_failing_with(monkeypatch, exc):
    from airflow.providers.docker.operators.docker import DockerOperator
    from statcast_common.operators import PipelineContainer

    def fail(self, context):
        raise exc

    monkeypatch.setattr(DockerOperator, "execute", fail)
    return PipelineContainer(task_id="gate", image="x", fail_fast_exit_codes={3})


def test_a_data_failure_exit_code_raises_the_no_retry_exception(dagbag, monkeypatch):
    from airflow.providers.docker.exceptions import DockerContainerFailedException
    from airflow.sdk.exceptions import AirflowFailException

    task = _container_failing_with(
        monkeypatch, DockerContainerFailedException("Docker container failed: {'StatusCode': 3}")
    )
    with pytest.raises(AirflowFailException, match="exit code 3"):
        task.execute({})


@pytest.mark.parametrize("message", ["Docker container failed: {'StatusCode': 1}", "Docker container failed"])
def test_a_crash_stays_a_normal_retryable_failure(dagbag, monkeypatch, message):
    from airflow.providers.docker.exceptions import DockerContainerFailedException
    from airflow.sdk.exceptions import AirflowFailException

    task = _container_failing_with(monkeypatch, DockerContainerFailedException(message))
    with pytest.raises(DockerContainerFailedException) as raised:
        task.execute({})
    assert not isinstance(raised.value, AirflowFailException)


def test_an_infrastructure_error_outside_the_container_is_not_swallowed(dagbag, monkeypatch):
    # 2026-12-09: the task's API token expired ("Invalid auth token"); that must reach Airflow's retry logic
    task = _container_failing_with(monkeypatch, RuntimeError("API_SERVER_ERROR: 403 Invalid auth token"))
    with pytest.raises(RuntimeError, match="Invalid auth token"):
        task.execute({})
