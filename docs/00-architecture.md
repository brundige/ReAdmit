# 00 · Architecture: the big picture

> **Goal:** understand what you're building and why each piece exists before writing
> any code.

## The problem

A hospital network runs on **operational systems**: its electronic health record
(EHR) database stores patients and hospital stays (encounters). These databases are
built for many small, fast reads and writes ("admit this patient"), not for questions
like *"30-day readmission rate by hospital and condition, month by month, compared
with the national benchmark"*. Running those analytical queries on the clinical
database slows it down, and the data is messy anyway.

On top of that, the benchmark lives somewhere else entirely: the Centers for Medicare
& Medicaid Services (CMS) publishes hospital information and readmission figures as
public files a few times a year.

So we copy both sources, on an interval, into a separate **analytical platform**,
clean and combine them there, and point dashboards at the result. That's a data
pipeline.

### The two sources

| Source | Real? | Shape | How we ingest it |
|---|---|---|---|
| **CMS Provider Data**: Hospital General Information + Hospital Readmissions Reduction Program (HRRP) | Real, public | CSV files, full snapshot per release | Check the CMS API daily; download new versions to a landing zone; load into bronze |
| **EHR**: patients and encounters at 50 real hospitals | Synthetic (no real patients) | Postgres tables, rows updated in place | Incremental JDBC extract every 30 minutes |

## The lakehouse pattern

Older designs loaded everything into a proprietary data warehouse. A **lakehouse**
keeps data as open files (Parquet) in cheap object storage, and adds a **table
format** (Iceberg) that gives those files database features: transactions, updates,
deletes, schema changes, and time travel. Any engine that speaks Iceberg (Spark,
Trino, Flink, DuckDB, Snowflake…) can read the same tables. You're never locked in.

```mermaid
flowchart TB
    subgraph Engines
        S[Spark<br/>writes and transforms]
        T[Trino<br/>serves BI queries]
    end
    C[Iceberg REST catalog<br/>which tables exist, where is their current metadata]
    O[(Object storage - RustFS<br/>Parquet data files + Iceberg metadata files)]
    S --> C
    T --> C
    S --> O
    T --> O
```

## The medallion layers

We organise tables into three layers (Iceberg *namespaces*):

| Layer | Contents | Rules |
|---|---|---|
| **Bronze** | Raw copies of source rows and CMS file snapshots, plus ingestion metadata | Append-only. Never modified. Your safety net: anything downstream can be rebuilt from here. |
| **Silver** | One clean, current row per business entity | Deduplicated, typed, validated, standardised. Bad rows go to `quarantine`. |
| **Gold** | Business-ready models: star schema + marts | Shaped for questions people ask. What dashboards read. |

Two helper namespaces:

- `quarantine`: rows that failed validation, with the reason. Never silently dropped.
- `ops`: pipeline bookkeeping: watermarks and data-quality results.

## How a run works

Once a day Airflow checks CMS for a new release (`cms_reference`), and every 30
minutes it runs the main pipeline:

```mermaid
sequenceDiagram
    participant AF as Airflow
    participant PG as EHR Postgres
    participant BR as Bronze
    participant SV as Silver
    participant GD as Gold
    participant TR as Trino
    AF->>PG: ingest_bronze: rows with updated_at > watermark
    PG-->>BR: append raw rows
    AF->>SV: build_silver: new bronze rows → dedupe, clean, MERGE<br/>(+ newest CMS snapshot if any)
    SV-->>SV: data-quality checks
    AF->>GD: build_gold: dims, readmission fact, mart vs CMS
    GD-->>GD: data-quality checks
    AF->>TR: verify_serving: can BI read fresh data?
```

## Design principles you'll practise

1. **Incremental.** Each step processes only what changed since last time
   (watermarks), so runs stay fast as data grows.
2. **Idempotent.** Running a step twice gives the same result. Retries and
   re-runs are safe. (`MERGE` with version guards, atomic table replaces.)
3. **Immutable raw layer.** Bronze is never edited, so bugs in cleaning logic are
   fixable by replaying.
4. **Fail loudly, quarantine quietly.** Broken *assumptions* stop the pipeline
   (error checks); broken *rows* are set aside with a reason (quarantine).
5. **Pure transforms.** Cleaning and modeling logic are plain functions
   (DataFrame in → DataFrame out), so they're unit-testable without any
   infrastructure.
6. **Config from the environment.** The same code runs on your laptop and in
   containers.

## Services and ports

| Service | What it is | URL on your machine |
|---|---|---|
| `rustfs` | S3-compatible object storage | API `localhost:9000`, console http://localhost:9001 |
| `iceberg-rest` | Iceberg REST catalog | http://localhost:8181 |
| `source-db` | Postgres with the synthetic EHR | `localhost:5433` |
| `airflow` | Scheduler + UI | http://localhost:8080 |
| `airflow` (Spark UI) | UI of the Spark job running right now | http://localhost:4040 |
| `trino` | SQL query engine | http://localhost:8081 |
| `superset` | Dashboards | http://localhost:8088 |

## The finished project

```text
lakehouse/
├── docker-compose.yml          # every service
├── .env                        # local credentials
├── requirements.txt
├── data/landing/               # raw CMS files, exactly as downloaded
├── infra/
│   ├── airflow/                # Airflow image with Java + PySpark
│   ├── superset/               # Superset image with the Trino driver
│   ├── trino/catalog/          # Trino → Iceberg connection
│   └── source-db/              # Postgres schema for the EHR
├── src/lakehouse/
│   ├── config.py               # settings from env vars
│   ├── spark.py                # SparkSession factory
│   ├── ops/                    # table helpers, watermarks
│   ├── source/                 # CMS downloader, EHR simulator
│   ├── transform/              # silver rules (pure functions)
│   ├── quality/                # data-quality framework + checks
│   ├── model/star.py           # gold models (pure functions)
│   └── jobs/                   # runnable entry points
├── dags/                       # Airflow DAGs
└── tests/                      # pytest unit tests
```

## Checkpoint

You should be able to answer, in a sentence each:

- Why not run dashboards directly on the EHR's Postgres?
- What does Iceberg add on top of Parquet files?
- Why is bronze append-only?

Next: [01 · Dev environment →](01-dev-environment.md)
