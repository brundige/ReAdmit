"""Daily: check CMS for new versions of the reference files and load them into bronze.

CMS refreshes these datasets a few times a year, so most runs find nothing new
and finish in seconds - checking often is cheap, and you pick up a new
release within a day.
"""
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="cms_reference",
    schedule="40 6 * * *",            # 06:40 UTC daily
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=15)},  # public APIs flake
    tags=["lakehouse", "cms"],
) as dag:
    download = BashOperator(
        task_id="download_new_versions",
        bash_command="python -m lakehouse.source.cms",
        execution_timeout=timedelta(minutes=15),
    )
    load_bronze = BashOperator(
        task_id="ingest_cms_bronze",
        bash_command="python -m lakehouse.jobs.ingest_cms",
        execution_timeout=timedelta(minutes=20),
    )
    download >> load_bronze