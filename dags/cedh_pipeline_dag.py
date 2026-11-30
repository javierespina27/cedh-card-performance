"""Pipeline cEDH diario: ingesta -> Silver -> Gold -> modelo.

    ingest_topdeck ──┐
                     ├──► silver ──► gold ──► model
    ingest_scryfall ─┘

- Las dos ingestas no dependen entre sí y corren en paralelo.
- Cada paso de Spark es una tarea (y un proceso) distinta: la memoria de la JVM
  se libera entre pasos y, si falla uno, se reintenta solo ese.
- El pipeline vive en su propio entorno virtual (CEDH_PYTHON), separado del de
  Airflow, para que sus dependencias (PySpark, Delta...) no choquen.
- Todas las tareas son idempotentes: relanzarlas no duplica datos.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = os.getenv("CEDH_PROJECT_DIR", "/opt/cedh")
PIPELINE_PYTHON = os.getenv("CEDH_PYTHON", "/opt/cedh-venv/bin/python")


def pipeline_step(task_id: str, step: str, timeout_minutes: int) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"{PIPELINE_PYTHON} -m cedh_pipeline.run {step}",
        cwd=PROJECT_DIR,
        env={"PYTHONPATH": f"{PROJECT_DIR}/src"},
        append_env=True,  # conserva LAKE_ROOT, credenciales, TOPDECK_API_KEY...
        execution_timeout=timedelta(minutes=timeout_minutes),
    )


with DAG(
    dag_id="cedh_card_performance",
    description="TopDeck + Scryfall -> Bronze/Silver/Gold (Delta en MinIO) -> modelo MLlib",
    schedule="37 6 * * *",  # todos los días a las 06:37 (hora de Madrid)
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/Madrid"),
    catchup=False,          # no recalcula los días pasados al activarlo
    max_active_runs=1,      # nunca dos ejecuciones a la vez sobre el mismo lago
    default_args={
        "owner": "javi",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["cedh", "spark", "delta", "minio"],
    doc_md=__doc__,
) as dag:
    ingest_topdeck = pipeline_step("ingest_topdeck", "ingest-topdeck", timeout_minutes=60)
    ingest_scryfall = pipeline_step("ingest_scryfall", "ingest-scryfall", timeout_minutes=15)
    silver = pipeline_step("silver", "silver", timeout_minutes=45)
    gold = pipeline_step("gold", "gold", timeout_minutes=30)
    model = pipeline_step("model", "model", timeout_minutes=30)

    [ingest_topdeck, ingest_scryfall] >> silver >> gold >> model
