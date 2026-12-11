"""Main pipeline: source -> bronze -> silver -> gold -> verify serving layer."""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="lakehouse_pipeline",
    description="Ingest, clean, model and publish EHR readmission data",
    schedule="*/30 * * * *",          # every 30 minutes
    start_date=datetime(2026, 1, 1),
    catchup=False,                    # don't run all the missed intervals since start_date
    max_active_runs=1,                # never let two runs overlap (watermarks!)
    default_args=default_args,
    tags=["lakehouse"],
) as dag:
    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command="python -m lakehouse.jobs.ingest_bronze",
        execution_timeout=timedelta(minutes=20),
    )
    build_silver = BashOperator(
        task_id="build_silver",
        bash_command="python -m lakehouse.jobs.build_silver",
        execution_timeout=timedelta(minutes=20),
    )
    build_gold = BashOperator(
        task_id="build_gold",
        bash_command="python -m lakehouse.jobs.build_gold",
        execution_timeout=timedelta(minutes=20),
    )
    verify_serving = BashOperator(
        task_id="verify_serving",
        bash_command="python -m lakehouse.jobs.verify_serving",
        retries=0,
    )

    ingest_bronze >> build_silver >> build_gold >> verify_serving