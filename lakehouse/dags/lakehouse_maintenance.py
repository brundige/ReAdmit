"""Nightly Iceberg maintenance: compaction, snapshot expiry, orphan cleanup."""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="lakehouse_maintenance",
    schedule="15 3 * * *",            # 03:15 UTC daily
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["lakehouse", "maintenance"],
) as dag:
    BashOperator(
        task_id="iceberg_maintenance",
        bash_command="python -m lakehouse.jobs.maintenance",
        execution_timeout=timedelta(hours=1),
    )