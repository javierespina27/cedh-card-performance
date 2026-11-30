"""Validación del DAG de Airflow (se salta si Airflow no está instalado).

En la CI hay un job aparte que instala Airflow 3.4 y ejecuta este test.
"""
import os
import tempfile
from datetime import timedelta
from pathlib import Path

import pytest

os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-test-"))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert bag.import_errors == {}, bag.import_errors
    return bag.dags["cedh_card_performance"]


def test_dependencies(dag):
    up = {t.task_id: set(t.upstream_task_ids) for t in dag.tasks}
    assert up == {
        "ingest_topdeck": set(),
        "ingest_scryfall": set(),
        "silver": {"ingest_topdeck", "ingest_scryfall"},
        "gold": {"silver"},
        "model": {"gold"},
    }


def test_schedule_and_safety(dag):
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert str(dag.timezone) == "Europe/Madrid"
    assert "37 6 * * *" in str(dag.timetable)


def test_tasks_call_the_pipeline_cli(dag):
    for task in dag.tasks:
        assert task.retries == 2
        assert task.execution_timeout <= timedelta(hours=1)
        assert "-m cedh_pipeline.run" in task.bash_command
        assert task.env["PYTHONPATH"].endswith("/src")
        assert task.append_env is True
