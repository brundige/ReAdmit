# 10 · Orchestration with Airflow

> **Goal:** run the pipeline automatically every 30 minutes, with retries, ordering,
> logs and a UI, plus a simulator that keeps the source busy and a nightly
> maintenance job.

## Concepts

An **orchestrator** decides *when* jobs run, in *what order*, and what happens when
they fail. In Airflow you describe a **DAG** (directed acyclic graph) of **tasks** in
Python:

```mermaid
flowchart LR
    ingest_bronze --> build_silver --> build_gold --> verify_serving
```

Key settings you'll use:

| Setting | Meaning |
|---|---|
| `schedule="*/30 * * * *"` | Cron: every 30 minutes |
| `catchup=False` | Don't run every missed interval since `start_date` when the DAG is first switched on |
| `max_active_runs=1` | Never run two copies at once. Essential: two runs would race on the same watermarks |
| `retries=2` | Transient failures (network blip, container restart) heal themselves |
| `execution_timeout` | Kill a hung task instead of blocking every future run |

### Airflow runs the code, it doesn't contain it

Each task is a `BashOperator` running `python -m lakehouse.jobs.…`, the same command
you've been running by hand. Business logic stays in `src/`, testable without
Airflow, and the DAG file is only wiring. You could swap Airflow for Dagster or cron
without touching a job.

### Watermarks vs Airflow's data intervals

Airflow gives every run a *data interval* ("10:00–10:30"). Many pipelines filter on
it, which makes backfills easy. Ours uses watermarks instead: each run processes
*whatever is new*, so a run that was skipped or failed is simply caught up by the
next one. The trade-off: "re-run the 3 March interval" isn't meaningful here.
Recovery means resetting a watermark (chapter 12).

### How Spark runs inside Airflow

We build an Airflow image that also contains Java and PySpark. Each task starts a
local-mode Spark JVM inside the Airflow container, runs, and exits.
`AIRFLOW__CORE__PARALLELISM: 2` caps it at two concurrent tasks so your laptop isn't
running five JVMs at once. In production you'd submit to a Spark cluster instead
(chapter 15).

## Steps

### 1. The Airflow image

**`infra/airflow/Dockerfile`**

```dockerfile
FROM apache/airflow:3.3.2-python3.12

# Spark needs a Java runtime. default-jre-headless installs the distro's
# default JDK (17 or 21), both supported by Spark 4.1.
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
# Folder for Spark's downloaded jars (mounted as a volume so they persist)
RUN mkdir -p /opt/airflow/ivy
COPY requirements.txt /tmp/requirements.txt
# Pin apache-airflow to the image's version so pip can't upgrade/downgrade it
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt
```

**`infra/airflow/requirements.txt`**

```text
pyspark>=4.1.3,<4.2
psycopg[binary]>=3.2
trino>=0.330
```

### 2. The DAGs

**`dags/lakehouse_pipeline.py`**

```python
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
    description="Ingest, clean, model and publish shop data",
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
```

**`dags/shop_simulator.py`**

```python
"""Keeps the fake shop busy so the pipeline always has new data to process."""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="shop_simulator",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["simulator"],
) as dag:
    BashOperator(
        task_id="generate_activity",
        bash_command="python -m lakehouse.source.generator --ticks 3",
    )
```

**`dags/lakehouse_maintenance.py`**

```python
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
```

The maintenance job itself is covered in chapter 12. Create it now so the DAG
imports cleanly:

**`src/lakehouse/jobs/maintenance.py`**

```python
"""Daily Iceberg table maintenance.

Every commit (append, MERGE, replace) creates a new snapshot and new files.
Frequent small batches mean lots of small files and old snapshots piling
up. This job:

  rewrite_data_files  - compacts small files into bigger ones
  rewrite_manifests   - compacts the metadata that lists those files
  expire_snapshots    - deletes snapshots older than N days (ends time travel there)
  remove_orphan_files - deletes files no snapshot references (e.g. from failed writes)

Run:  python -m lakehouse.jobs.maintenance
"""
from lakehouse.config import CATALOG
from lakehouse.spark import get_spark

KEEP_SNAPSHOT_DAYS = 7
ORPHAN_MIN_AGE_DAYS = 3  # never delete files younger than any in-flight write


def list_tables(spark, namespaces=("bronze", "silver", "gold", "quarantine", "ops")):
    found = []
    for ns in namespaces:
        for row in spark.sql(f"SHOW TABLES IN {ns}").collect():
            found.append(f"{ns}.{row['tableName']}")
    return found


def ts_days_ago(spark, days: int) -> str:
    return spark.sql(
        f"SELECT date_format(current_timestamp() - INTERVAL {days} DAYS, "
        f"'yyyy-MM-dd HH:mm:ss') AS ts"
    ).first()["ts"]


def main() -> None:
    spark = get_spark("maintenance")
    expire_before = ts_days_ago(spark, KEEP_SNAPSHOT_DAYS)
    orphan_before = ts_days_ago(spark, ORPHAN_MIN_AGE_DAYS)

    for table in list_tables(spark):
        print(f"[maintenance] {table}")
        spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{table}')").show(truncate=False)
        spark.sql(f"CALL {CATALOG}.system.rewrite_manifests(table => '{table}')").show(truncate=False)
        spark.sql(
            f"CALL {CATALOG}.system.expire_snapshots(table => '{table}', "
            f"older_than => TIMESTAMP '{expire_before}', retain_last => 10)"
        ).show(truncate=False)
        spark.sql(
            f"CALL {CATALOG}.system.remove_orphan_files(table => '{table}', "
            f"older_than => TIMESTAMP '{orphan_before}')"
        ).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
```

### 3. Add the services

```yaml
  # ----------------------------------------------------------- orchestration
  airflow-db:
    image: postgres:17
    environment:
      POSTGRES_DB: airflow
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
    volumes:
      - airflow-db-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U airflow -d airflow"]
      interval: 5s
      retries: 10

  airflow:
    build: ./infra/airflow
    command: standalone
    depends_on:
      airflow-db:
        condition: service_healthy
      source-db:
        condition: service_healthy
    environment:
      <<: *s3-env
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@airflow-db:5432/airflow
      AIRFLOW__CORE__LOAD_EXAMPLES: "false"
      AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS: "true"   # no login, local learning only
      AIRFLOW__CORE__PARALLELISM: "2"                         # at most 2 Spark JVMs at once
      PYTHONPATH: /opt/airflow/src
      # Our job config (see src/lakehouse/config.py), using Docker service names
      S3_ENDPOINT: http://rustfs:9000
      S3_ACCESS_KEY: ${S3_ACCESS_KEY}
      S3_SECRET_KEY: ${S3_SECRET_KEY}
      ICEBERG_REST_URI: http://iceberg-rest:8181
      SOURCE_JDBC_URL: jdbc:postgresql://source-db:5432/shop
      SOURCE_DSN: postgresql://${SOURCE_USER}:${SOURCE_PASSWORD}@source-db:5432/shop
      SOURCE_USER: ${SOURCE_USER}
      SOURCE_PASSWORD: ${SOURCE_PASSWORD}
      TRINO_HOST: trino
      TRINO_PORT: "8080"
      SPARK_IVY_DIR: /opt/airflow/ivy
      SPARK_DRIVER_MEMORY: 2g
    ports:
      - "8080:8080"   # Airflow UI
      - "4040:4040"   # Spark UI of the job currently running
    volumes:
      - ./dags:/opt/airflow/dags
      - ./src:/opt/airflow/src
      - airflow-ivy:/opt/airflow/ivy
      - airflow-logs:/opt/airflow/logs
```

Add `airflow-db-data:`, `airflow-ivy:` and `airflow-logs:` to the top-level
`volumes:`.

What's going on:

- **`command: standalone`** runs all of Airflow's components (API server/UI,
  scheduler, DAG processor, triggerer) in one container. Perfect for learning; in
  production each runs separately.
- **Postgres metadata DB** (`airflow-db`): Airflow records every run, task state and
  log pointer there. Separate from the shop's database: platform data and business
  data don't mix.
- **`SIMPLE_AUTH_MANAGER_ALL_ADMINS`** turns off login. Never do this anywhere
  reachable from a network.
- **Bind mounts** `./dags` and `./src` mean edits in PyCharm are picked up live
  without rebuilding the image.
- **Environment variables** override `config.py` defaults with Docker service names
  (`rustfs:9000` instead of `localhost:9000`). Same code, different wiring.
- **`airflow-ivy` volume** keeps Spark's downloaded jars between runs.

### 4. Start it

```bash
$ docker compose up -d --build airflow
$ docker compose logs -f airflow     # wait until the scheduler and api-server are up
```

Open http://localhost:8080.

> ⚠️ **From now on, Airflow owns the pipeline.** Don't also run the jobs by hand from
> PyCharm at the same time: two processes moving the same watermarks will trip over
> each other. Pause the DAG first if you want to experiment manually.

### 5. Run it

1. In the DAG list, **unpause** `shop_simulator` (toggle on the left). It starts
   generating source activity every 5 minutes.
2. **Unpause** `lakehouse_pipeline`, then click **Trigger** (▶) to run it now instead
   of waiting for the next half hour.
3. Open the run's **Grid** view and watch the four tasks go green. Click a task →
   **Logs** to see the same `[bronze] …`, `[silver] …`, `[dq] …` output you saw in
   PyCharm.
4. While `build_silver` is running, open http://localhost:4040: the live Spark UI
   for that job (jobs, stages, SQL plans). It disappears when the task finishes.
5. **Unpause** `lakehouse_maintenance`. It runs nightly.

Useful CLI equivalents:

```bash
$ docker compose exec airflow airflow dags list
$ docker compose exec airflow airflow dags trigger lakehouse_pipeline
$ docker compose exec airflow airflow dags list-runs lakehouse_pipeline
# run one task in isolation, without recording state (great for debugging)
$ docker compose exec airflow airflow tasks test lakehouse_pipeline build_gold
```

### 6. Watch a failure and a retry

Break something on purpose: run `docker compose stop trino`, then trigger the
pipeline. `verify_serving` fails (it
has `retries=0`), the run turns red, and the earlier tasks stay green. Start Trino
again and click the failed task → **Clear**. Airflow re-runs just that task.

## Checkpoint

- `lakehouse_pipeline` runs every 30 minutes and goes green.
- `shop_simulator` keeps adding data, and each pipeline run ingests some.
- You've read task logs and seen the Spark UI.

## Exercises

1. Change the schedule to every 10 minutes. What happens if a run takes longer than
   10 minutes? (Look at `max_active_runs`.)
2. Add an `on_failure_callback` to `default_args` that prints the failed task id.
   Then imagine it posting to Slack.
3. Split `build_silver` into one task per entity using a loop in the DAG file. What
   do you gain, and what do you pay in JVM start-up time?

```bash
$ git add -A && git commit -m "Airflow orchestration"
```

Next: [11 · Dashboards with Superset →](11-dashboards-superset.md)
