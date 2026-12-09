# Appendix B · Reference

## The complete `docker-compose.yml`

After chapter 11 your file should look like this (chapter 14 adds `kafka` and
`kafka-connect` on top).

**`docker-compose.yml`**

```yaml
name: lakehouse

x-s3-env: &s3-env
  AWS_ACCESS_KEY_ID: ${S3_ACCESS_KEY}
  AWS_SECRET_ACCESS_KEY: ${S3_SECRET_KEY}
  AWS_REGION: ${AWS_REGION}
  AWS_REQUEST_CHECKSUM_CALCULATION: when_required
  AWS_RESPONSE_CHECKSUM_VALIDATION: when_required

services:
  # ---------------------------------------------------------------- storage
  rustfs:
    image: rustfs/rustfs:latest
    command: /data
    environment:
      RUSTFS_ACCESS_KEY: ${S3_ACCESS_KEY}
      RUSTFS_SECRET_KEY: ${S3_SECRET_KEY}
      RUSTFS_ADDRESS: ":9000"
      RUSTFS_CONSOLE_ADDRESS: ":9001"
      RUSTFS_CONSOLE_ENABLE: "true"
    ports:
      - "9000:9000"   # S3 API
      - "9001:9001"   # web console
    volumes:
      - rustfs-data:/data

  create-buckets:
    image: amazon/aws-cli:latest
    depends_on:
      - rustfs
    environment:
      <<: *s3-env
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        until aws --endpoint-url http://rustfs:9000 s3 ls >/dev/null 2>&1; do
          echo "waiting for rustfs..."; sleep 2
        done
        aws --endpoint-url http://rustfs:9000 s3 mb s3://warehouse || true
        echo "bucket ready"
    restart: "no"

  # ---------------------------------------------------------------- catalog
  iceberg-rest:
    image: apache/iceberg-rest-fixture:latest
    user: root   # so it can write its SQLite file into the volume
    depends_on:
      - create-buckets
    environment:
      <<: *s3-env
      CATALOG_CATALOG__IMPL: org.apache.iceberg.jdbc.JdbcCatalog
      CATALOG_URI: jdbc:sqlite:file:/catalog/iceberg_catalog.db
      CATALOG_WAREHOUSE: s3://warehouse/
      CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
      CATALOG_S3_ENDPOINT: http://rustfs:9000
      CATALOG_S3_PATH__STYLE__ACCESS: "true"
    ports:
      - "8181:8181"
    volumes:
      - iceberg-catalog:/catalog

  # ---------------------------------------------------------- source system
  source-db:
    image: postgres:17
    environment:
      POSTGRES_DB: ehr
      POSTGRES_USER: ${SOURCE_USER}
      POSTGRES_PASSWORD: ${SOURCE_PASSWORD}
    ports:
      - "5433:5432"
    volumes:
      - source-db-data:/var/lib/postgresql/data
      - ./infra/source-db:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${SOURCE_USER} -d ehr"]
      interval: 5s
      retries: 10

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
    user: "${AIRFLOW_UID:-50000}:0"   # Linux: set AIRFLOW_UID to your `id -u` in .env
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
      SOURCE_JDBC_URL: jdbc:postgresql://source-db:5432/ehr
      SOURCE_DSN: postgresql://${SOURCE_USER}:${SOURCE_PASSWORD}@source-db:5432/ehr
      SOURCE_USER: ${SOURCE_USER}
      SOURCE_PASSWORD: ${SOURCE_PASSWORD}
      TRINO_HOST: trino
      TRINO_PORT: "8080"
      SPARK_IVY_DIR: /opt/airflow/ivy
      SPARK_DRIVER_MEMORY: 2g
      LANDING_DIR: /opt/airflow/landing
    ports:
      - "8080:8080"   # Airflow UI
      - "4040:4040"   # Spark UI of the job currently running
    volumes:
      - ./dags:/opt/airflow/dags
      - ./src:/opt/airflow/src
      - ./data/landing:/opt/airflow/landing   # CMS files, shared with PyCharm
      - airflow-ivy:/opt/airflow/ivy
      - airflow-logs:/opt/airflow/logs

  # ----------------------------------------------------------------- serving
  trino:
    image: trinodb/trino:481
    depends_on:
      - iceberg-rest
    environment:
      S3_ACCESS_KEY: ${S3_ACCESS_KEY}
      S3_SECRET_KEY: ${S3_SECRET_KEY}
    ports:
      - "8081:8080"
    volumes:
      - ./infra/trino/catalog:/etc/trino/catalog:ro

  superset:
    build: ./infra/superset
    depends_on:
      - trino
    environment:
      SUPERSET_SECRET_KEY: ${SUPERSET_SECRET_KEY}
    ports:
      - "8088:8088"
    volumes:
      - superset-home:/app/superset_home
    command:
      - /bin/sh
      - -c
      - |
        superset db upgrade &&
        (superset fab create-admin --username admin --firstname Admin --lastname User \
           --email admin@example.com --password admin || true) &&
        superset init &&
        superset run -h 0.0.0.0 -p 8088 --with-threads

volumes:
  rustfs-data:
  iceberg-catalog:
  source-db-data:
  airflow-db-data:
  airflow-ivy:
  airflow-logs:
  superset-home:
```

## The production override

**`docker-compose.prod.yml`**

```yaml
# Overrides for a small always-on server (e.g. Oracle Cloud Always Free: 2 OCPU / 12 GB).
# Use together with the main file:
#   docker compose --env-file .env.prod -f docker-compose.yml -f docker-compose.prod.yml up -d
services:
  rustfs:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:9000:9000"
      - "127.0.0.1:9001:9001"
  iceberg-rest:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:8181:8181"
  source-db:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:5433:5432"
  airflow-db:
    restart: unless-stopped
  airflow:
    restart: unless-stopped
    environment:
      AIRFLOW__CORE__PARALLELISM: "1"      # one Spark JVM at a time
      SPARK_DRIVER_MEMORY: 1536m
    ports: !override
      - "127.0.0.1:8080:8080"
      - "127.0.0.1:4040:4040"
  trino:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:8081:8080"
    volumes:
      - ./infra/trino/jvm.config:/etc/trino/jvm.config:ro
  superset:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:8088:8088"
```

## Project tree

```text
lakehouse/
├── .env
├── .gitignore
├── docker-compose.yml
├── docker-compose.prod.yml
├── requirements.txt
├── data/landing/cms/{hospitals,hrrp}/<version>/   (downloaded, git-ignored)
├── dags/
│   ├── lakehouse_maintenance.py
│   ├── lakehouse_pipeline.py
│   ├── cms_reference.py
│   └── ehr_simulator.py
├── infra/
│   ├── airflow/{Dockerfile, requirements.txt}
│   ├── debezium/ehr-connector.json         (chapter 14)
│   ├── source-db/01_schema.sql
│   ├── superset/Dockerfile
│   └── trino/{catalog/lakehouse.properties, jvm.config}
├── src/lakehouse/
│   ├── config.py
│   ├── spark.py
│   ├── jobs/
│   │   ├── bootstrap.py
│   │   ├── ingest_bronze.py
│   │   ├── ingest_cms.py
│   │   ├── build_silver.py
│   │   ├── build_gold.py
│   │   ├── verify_serving.py
│   │   ├── maintenance.py
│   │   ├── ingest_cdc.py                   (chapter 14)
│   │   └── build_silver_cdc.py             (chapter 14)
│   ├── model/star.py
│   ├── ops/{tables.py, watermarks.py}
│   ├── quality/{checks.py, silver_checks.py}
│   ├── source/{cms.py, simulation.py, generator.py}
│   └── transform/{cleaning.py, cms_cleaning.py, cdc_silver.py}
└── tests/
    ├── conftest.py
    ├── fixtures/{hospitals_sample.csv, hrrp_sample.csv}
    ├── test_simulation.py
    ├── test_cleaning.py
    ├── test_cms_cleaning.py
    ├── test_checks.py
    ├── test_star.py
    └── test_cdc.py
```

## Ports

| URL | Service | Login |
|---|---|---|
| http://localhost:9001 | RustFS console | `lakeadmin` / `lakeadmin-secret` |
| `localhost:9000` | S3 API | same |
| http://localhost:8181 | Iceberg REST catalog | — |
| `localhost:5433` | EHR Postgres | `ehr` / `ehr`, db `ehr` |
| http://localhost:8080 | Airflow | none (local only) |
| http://localhost:4040 | Spark UI (while a task runs) | — |
| http://localhost:8081 | Trino UI | any username |
| http://localhost:8088 | Superset | `admin` / `admin` |
| `localhost:29092` | Kafka (chapter 14) | — |
| http://localhost:8083 | Kafka Connect REST (chapter 14) | — |

## Command cheat sheet

```bash
# --- stack -----------------------------------------------------------------
docker compose up -d                       # start everything
docker compose up -d --build airflow       # rebuild one image and restart it
docker compose ps -a                       # status (incl. exited one-shot containers)
docker compose logs -f <service>           # follow logs
docker compose stop                        # stop, keep data
docker compose down -v                     # remove containers AND data (full reset)
docker stats                               # live CPU / memory per container

# --- jobs (from PyCharm's terminal, with .venv active) ----------------------
python -m lakehouse.jobs.bootstrap
python -m lakehouse.source.cms                       # check CMS, download new versions
python -m lakehouse.jobs.ingest_cms                  # landing zone -> bronze
python -m lakehouse.source.generator --ticks 10      # 10 simulated days
python -m lakehouse.jobs.ingest_bronze
python -m lakehouse.jobs.build_silver
python -m lakehouse.jobs.build_gold
python -m lakehouse.jobs.verify_serving
python -m lakehouse.jobs.maintenance
pytest -q

# --- the same jobs inside the Airflow container ----------------------------
docker compose exec airflow python -m lakehouse.jobs.build_gold

# --- Airflow ---------------------------------------------------------------
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags trigger lakehouse_pipeline
docker compose exec airflow airflow tasks test lakehouse_pipeline build_silver

# --- SQL shells ------------------------------------------------------------
docker compose exec source-db psql -U ehr -d ehr
docker compose exec trino trino --catalog lakehouse
```

## Handy Spark SQL for Iceberg

```sql
-- inspect
SELECT * FROM silver.encounters.snapshots;
SELECT * FROM silver.encounters.history;
SELECT file_path, record_count, file_size_in_bytes FROM silver.encounters.files;
SELECT * FROM silver.encounters.partitions;
DESCRIBE TABLE EXTENDED silver.encounters;

-- time travel
SELECT * FROM silver.encounters VERSION AS OF <snapshot_id>;
SELECT * FROM silver.encounters TIMESTAMP AS OF '2026-12-09 12:00:00';

-- recover
CALL lakehouse.system.rollback_to_snapshot('silver.encounters', <snapshot_id>);

-- maintain
CALL lakehouse.system.rewrite_data_files(table => 'silver.encounters');
CALL lakehouse.system.expire_snapshots(table => 'silver.encounters', older_than => TIMESTAMP '2026-12-01 00:00:00');
CALL lakehouse.system.remove_orphan_files(table => 'silver.encounters');

-- evolve
ALTER TABLE silver.patients ADD COLUMN preferred_language STRING;
ALTER TABLE gold.fct_encounters REPLACE PARTITION FIELD months(admit_ts) WITH days(admit_ts);
```

## Further reading

- Apache Iceberg docs: iceberg.apache.org/docs/latest (Spark: "Queries",
  "Writes", "Procedures")
- Spark SQL guide and performance tuning: spark.apache.org/docs/latest
- Airflow core concepts: airflow.apache.org/docs
- Trino Iceberg connector: trino.io/docs/current/connector/iceberg.html
- *The Data Warehouse Toolkit* (Kimball & Ross): the classic on dimensional modeling
- *Fundamentals of Data Engineering* (Reis & Housley): the big picture
- CMS Provider Data Catalog: data.cms.gov/provider-data (Hospitals topic, data dictionary PDF)
- CMS HRRP program and methodology pages: cms.gov (search "Hospital Readmissions Reduction Program")
