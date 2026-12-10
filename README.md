# ReAdmit

An enterprise-style data pipeline for evaluating **hospital 30-day readmission rates**.

ReAdmit combines **public CMS hospital data** with a **synthetic electronic health record
(EHR) system**. It ingests both into a lakehouse, cleans and models them, and compares each
hospital's observed readmission rates with the rates CMS publishes under the Hospital
Readmissions Reduction Program (HRRP). An AI forecasting layer then uses current patient
trends to predict where key metrics are heading.

```mermaid
flowchart LR
    EHR[(Synthetic EHR<br/>PostgreSQL)] --> B[Bronze<br/>raw]
    CMS[CMS Provider Data API] --> L[Landing zone] --> B
    B -->|dedupe + clean| S[Silver<br/>conformed]
    S -->|star schema| G[Gold<br/>readmission marts]
    G --> AI[AI forecasting<br/>predicted metrics]
    AI --> G
    G --> T[Trino] --> D[Dashboards]
    subgraph Lakehouse [Apache Iceberg tables on S3-compatible storage]
        B
        S
        G
    end
```

## AI forecasting

A predictive component trains on the gold-layer history and forecasts key metrics from
current patient trends:

| Metric | Prediction |
|---|---|
| **30-day readmission rate** | Projected rate per hospital and HRRP condition over the coming weeks |
| **Excess readmission ratio** | Expected vs. predicted readmissions, an early signal of HRRP payment penalty risk |
| **Patient readmission risk** | Likelihood that a discharged patient is readmitted within 30 days |
| **Admission volume** | Expected admissions by hospital and condition |
| **Length of stay** | Expected stay by condition and facility |

Forecasts are written back to the lakehouse as `gold` tables, alongside the observed
metrics. That way the dashboards can show actual vs. predicted values and flag hospitals
that are trending toward a penalty before it shows up in CMS data. Each run records the
model version and its accuracy against actual outcomes, so you can track drift over time.

## Data sources

| Source | What it is |
|---|---|
| **CMS Hospital General Information** (`xubh-q36u`) | Real list of hospitals, one row per facility (CCN) |
| **CMS HRRP** (`9n3s-kdb3`) | Real predicted and expected readmission rates by hospital and condition |
| **Synthetic EHR** (PostgreSQL) | Simulated patients and encounters at real CMS hospitals. Readmissions are driven by each hospital's CMS predicted rate, and about 4% of records are deliberately dirty. All patients are fake. |

The simulation covers the six HRRP cohorts: AMI, heart failure, pneumonia, COPD, CABG and
hip/knee replacement.

## Stack

| Layer | Technology |
|---|---|
| Object storage | RustFS (S3-compatible) |
| Table format | Apache Iceberg |
| Catalog | Iceberg REST catalog |
| Processing | Apache Spark 4.1 (PySpark) |
| Source database | PostgreSQL 17 |
| AI forecasting *(planned)* | Spark MLlib / Python ML on gold-layer features |
| Serving *(planned)* | Trino |
| Orchestration *(planned)* | Apache Airflow |
| Dashboards *(planned)* | Apache Superset |

## Status

- [x] Storage, catalog and Spark/Iceberg setup
- [x] Lakehouse namespaces: `bronze`, `silver`, `gold`, `quarantine`, `ops`
- [x] CMS downloader that only fetches new versions of each dataset
- [x] EHR source schema and simulator
- [x] Bronze ingestion: incremental EHR extracts (watermarks) and versioned CMS snapshots
- [x] Silver cleaning: deduplicated, typed `patients`, `encounters`, `hospitals` and `hrrp`
- [ ] Silver data quality checks and quarantine
- [ ] Gold star schema and readmission marts
- [ ] AI forecasting of readmission rates, penalty risk, volume and length of stay
- [ ] Trino serving, Airflow orchestration and dashboards

## Getting started

Requires Docker, Python 3.12 and Java 17+.

```bash
cd lakehouse
cp .env.example .env                  # local-only credentials
docker compose up -d --wait           # RustFS, Iceberg REST catalog, Postgres EHR

python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export PYTHONPATH=src

python -m lakehouse.jobs.bootstrap              # create the lakehouse namespaces
python -m lakehouse.source.cms                  # download the CMS datasets
python -m lakehouse.source.generator --ticks 365  # simulate a year of EHR history

python -m lakehouse.jobs.ingest_bronze          # EHR tables -> bronze (incremental)
python -m lakehouse.jobs.ingest_cms             # CMS files -> bronze.cms_*
python -m lakehouse.jobs.build_silver           # bronze -> silver
pytest tests                                    # unit tests
```

Run the commands from the `lakehouse/` folder. Don't start a job while another
run of the same job is still going.

| Service | URL |
|---|---|
| RustFS console | http://localhost:9001 |
| Iceberg REST catalog | http://localhost:8181 |
| EHR database | `localhost:5433`, database `ehr` |

## Layout

```
lakehouse/
  docker-compose.yml     local stack
  infra/source-db/       EHR schema (runs on first Postgres start)
  src/lakehouse/
    config.py            catalog, namespaces, CMS dataset ids
    spark.py             Spark session wired to Iceberg + RustFS
    jobs/                pipeline jobs
    source/              CMS downloader, EHR simulator
  tests/
```
