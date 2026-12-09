# Build a Spark Lakehouse from Scratch

A hands-on tutorial that takes you from an empty folder to a working healthcare data
platform: data is **ingested on a schedule**, **cleaned**, **transformed**,
**modeled** into a star schema and **published to a dashboard**. Everything runs on
open-source tools on your own machine for free.

**The use case:** hospital 30-day readmissions. You'll combine **real public data
from CMS** (Hospital General Information and the Hospital Readmissions Reduction
Program) with a **synthetic patient-records (EHR) database** that simulates
admissions, discharges and readmissions at 50 real hospitals. Then you'll compare
each hospital's readmission rates from your own data with what CMS publishes.

```mermaid
flowchart LR
    A[(Synthetic EHR<br/>Postgres)] -->|JDBC, every 30 min| B[Bronze<br/>raw]
    CMS[CMS API<br/>real hospital data] -->|daily check,<br/>new files only| L[Landing zone] --> B
    B -->|dedupe + clean| C[Silver<br/>conformed]
    C -->|star schema| D[Gold<br/>marts]
    D --> E[Trino]
    E --> F[Superset<br/>dashboard]
    subgraph Lakehouse [Iceberg tables on S3-compatible storage]
        B
        C
        D
    end
    G[Airflow] -. schedules .-> B
    G -. schedules .-> C
    G -. schedules .-> D
```

## What you'll build

| Layer | Tool | You'll learn |
|---|---|---|
| Sources | CMS Provider Data API (real) + PostgreSQL 17 EHR simulator (synthetic) | File/API ingestion, database extracts, why source data is messy |
| Object storage | RustFS (S3-compatible) | Why lakehouses keep data in object storage |
| Table format | Apache Iceberg 1.12 | ACID tables, `MERGE`, snapshots, time travel |
| Catalog | Iceberg REST catalog | How different engines find the same tables |
| Processing | Apache Spark 4.1 (PySpark) | Batch ETL, windows, joins, incremental loads |
| Data quality | A small framework you write | Checks, severities, quarantine tables |
| Modeling | Star schema + readmissions mart | Grain, late-arriving facts, the HRRP 30-day rule |
| Orchestration | Apache Airflow 3 | DAGs, schedules, retries, idempotency |
| Serving | Trino | Fast SQL for BI tools on the same tables |
| Dashboards | Apache Superset 6 | Datasets, charts, dashboards, auto-refresh |

## Prerequisites

- **A computer with 16 GB RAM** (8 GB works up to chapter 9, the full stack wants ~10 GB)
- About **20 GB free disk**
- Comfort with Python and basic SQL; no Spark, Docker, Airflow or healthcare experience needed
- Internet access the first time (Docker images and Spark jars are downloaded once)

Chapter 01 walks through installing Docker, Java, Python and PyCharm.

## How to use this tutorial in PyCharm

1. Unzip this folder somewhere, e.g. `~/learn/spark-lakehouse-tutorial`.
2. In PyCharm: **File → Open…** and choose the folder. Open any `.md` file and
   click the **preview** icon (top-right of the editor) to read it rendered.
3. Turn on diagrams: **Settings → Languages & Frameworks → Markdown → Markdown
   Extensions → Mermaid** (click *Install* if prompted).
4. Build the actual project in a **separate** folder (chapter 01 creates
   `~/projects/lakehouse`). Keep the tutorial open in a second PyCharm window, or
   attach it to your project with **File → Open → Attach**.

Type the code rather than copy-pasting when you can; it is slower and you will learn
much more. Every file is shown in full, with its path in the heading above it.

## Chapters

| # | Chapter | What happens | Time |
|---|---|---|---|
| 00 | [Architecture](00-architecture.md) | The big picture and why each piece exists | 20 min |
| 01 | [Dev environment](01-dev-environment.md) | Docker, Java, Python, PyCharm, project skeleton | 45 min |
| 02 | [Storage and catalog](02-storage-and-catalog.md) | RustFS + Iceberg REST catalog in Docker | 30 min |
| 03 | [Spark meets Iceberg](03-spark-and-iceberg.md) | First Iceberg tables, snapshots, time travel | 60 min |
| 04 | [The sources](04-source-system.md) | Real CMS hospital data + a synthetic patient-records (EHR) database | 45 min |
| 05 | [Bronze: ingestion](05-ingestion-bronze.md) | Incremental DB extracts + versioned file snapshots | 75 min |
| 06 | [Silver: cleaning](06-silver-cleaning.md) | Dedupe, clean, type CMS placeholders, quarantine, tests | 90 min |
| 07 | [Data quality](07-data-quality.md) | A checks framework with severities and history | 45 min |
| 08 | [Gold: modeling](08-gold-modeling.md) | Star schema, readmission logic, mart vs CMS benchmarks | 90 min |
| 09 | [Serving with Trino](09-serving-trino.md) | Query the lakehouse with a second engine | 30 min |
| 10 | [Orchestration with Airflow](10-orchestration-airflow.md) | Run it all on an interval, hands-free | 60 min |
| 11 | [Dashboards with Superset](11-dashboards-superset.md) | Readmissions dashboard: ours vs CMS | 45 min |
| 12 | [Operations](12-operations.md) | Maintenance, recovery, replay, schema changes | 60 min |
| 13 | [Deploy for free (Oracle Cloud)](13-deploy-oracle-free.md) | Run it 24/7 on an Always Free VM | 60 min |
| 14 | [Next level: CDC with Kafka](14-cdc-kafka.md) | Debezium + Kafka + Structured Streaming | 90 min |
| 15 | [Scaling to enterprise](15-scaling-to-enterprise.md) | What changes when it's real | 20 min |
| A | [Troubleshooting](appendix-a-troubleshooting.md) | Common errors and fixes | — |
| B | [Reference](appendix-b-reference.md) | Final files, ports, command cheat sheet | — |

## Versions used

| Component | Version |
|---|---|
| Apache Spark / PySpark | 4.1.x (Scala 2.13) |
| Apache Iceberg | 1.12.0 |
| Apache Airflow | 3.3.2 |
| Trino | 481 |
| Apache Superset | 6.0.0 |
| PostgreSQL | 17 |
| RustFS | latest |
| Python | 3.12 |
| Java | 17 or 21 |

These versions were current in December 2026.

> **About the data.** The CMS files are public data from data.cms.gov. All patient
> data is **synthetic**: generated by the simulator, no real people. The readmission
> logic is a simplified teaching version of the CMS HRRP methodology (no risk
> adjustment, no planned-readmission exclusions). Don't use the results to judge real
> hospitals. If a newer release changes something,
check [Appendix A](appendix-a-troubleshooting.md) first; most breakages are a renamed
config property.

## Conventions

- `$ command` = run in a terminal (PyCharm's **Terminal** tool window works) from the
  project root, unless stated otherwise.
- Code blocks introduced with "in the Python console" are meant to be pasted into
  PyCharm's Python Console one block at a time.
- **Checkpoint** boxes tell you what you should see before moving on. Don't skip them:
  a problem caught early is ten times easier to fix.
