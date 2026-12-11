"""Keeps the synthetic EHR busy so the pipeline always has new data to process."""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="ehr_simulator",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["simulator"],
) as dag:
    BashOperator(
        task_id="generate_activity",
        bash_command="python -m lakehouse.source.generator --ticks 1",
    )