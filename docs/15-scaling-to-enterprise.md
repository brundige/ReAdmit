# 15 · Scaling to enterprise

> **Goal:** know what changes, and what doesn't, when this moves from a laptop to a
> company's production platform.

## What stays the same

This is the good news. Your **jobs, cleaning rules, models, checks, tests and DAG
structure** carry over unchanged. They only talk to "a Spark session", "an Iceberg
catalog" and "an S3 endpoint", all configured through environment variables. That's
the payoff of the design principles from chapter 00.

## What changes

| Concern | Tutorial | Enterprise |
|---|---|---|
| **Storage** | RustFS in a container | Amazon S3 / Azure ADLS / Google Cloud Storage, versioning on, lifecycle rules |
| **Catalog** | REST fixture + SQLite | Apache Polaris, AWS Glue, Unity Catalog or Nessie, with access control and credential vending |
| **Spark** | Local mode inside Airflow | A cluster: Spark on Kubernetes (Spark Kubernetes Operator), Amazon EMR, Google Dataproc or Databricks. Airflow *submits* jobs instead of running them |
| **Airflow** | `standalone`, no auth | Separate scheduler/API/workers, KubernetesExecutor or CeleryExecutor, SSO, or managed (MWAA, Cloud Composer, Astronomer) |
| **Ingestion** | JDBC watermarks or one Debezium connector | Debezium/Kafka at scale (or managed: Confluent, MSK), plus SaaS connectors (Airbyte, Fivetran) |
| **Trino** | Single node | Coordinator + autoscaling workers, result caching, resource groups, authentication |
| **BI** | Superset dev server | Superset behind Gunicorn + Redis cache + Postgres metadata, or Power BI / Tableau / Looker on Trino |
| **Secrets** | `.env` file | A secrets manager (Vault, AWS Secrets Manager) injected at runtime |
| **Infrastructure** | `docker compose` | Terraform for cloud resources, Helm charts on Kubernetes, separate dev/staging/prod |

## New disciplines

**CI/CD.** Every pull request runs `pytest` (your unit tests need only PySpark, no
infrastructure) and a linter. Merges to `main` build images and deploy DAGs to
staging, then to production after checks. A minimal GitHub Actions workflow:

```yaml
# .github/workflows/ci.yml
name: ci
on: [pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v4
        with: { distribution: temurin, java-version: "17" }
      - uses: actions/setup-python@v5
        with: { python-version: "3.12" }
      - run: pip install -r requirements.txt ruff
      - run: ruff check src dags tests
      - run: PYTHONPATH=src pytest -q
```

**Environments.** Separate catalogs (or namespaces) per environment. Never test
against production tables. Iceberg **branches** and catalogs like Nessie allow
"git for data": run a pipeline change against a branch, compare, merge.

**Data contracts.** Agree schemas and semantics with source-system owners, so the
schema change from chapter 12 is announced rather than discovered.

**SQL-first modeling.** Many teams move silver → gold logic to **dbt** (with the
Spark or Trino adapter): models as SQL files with built-in tests, docs and lineage.
Your PySpark models map directly to dbt models.

**Lineage and observability.** **OpenLineage** (with a Spark listener and an Airflow
provider) records which job read and wrote which table, so you can answer "which
dashboards break if this source is late?".

**Governance, especially for health data.** With real patients, names, MRNs,
birth dates and zip codes are **protected health information (PHI)**. In the US,
HIPAA governs who may see it and how it's secured. In practice:

- **Classify and tag** PHI columns from bronze onwards. Your catalog should know that
  `bronze.patients.mrn` is PHI.
- **Minimise:** keep identifiers in bronze and silver only, behind strict access, and
  give gold and dashboards de-identified data, as `dim_patient` already does (birth
  year and 3-digit zip only).
- **Control access:** role-based and row-level policies in the catalog and Trino (a
  hospital's analysts see only their hospital); every query audited.
- **Encrypt** storage and connections; sign a Business Associate Agreement (BAA)
  with any cloud provider that holds PHI.
- **Retention:** expire snapshots and delete old bronze partitions per policy.
  Remember that Iceberg time travel keeps "deleted" data until snapshots expire.

Get a privacy or compliance professional involved before real patient data touches
the platform. These notes are a starting point, not legal advice.

**Cost.** Partitioning and compaction (chapter 12) cut compute; lifecycle rules move
old bronze data to cheaper storage tiers; autoscaling clusters shut down when idle.

## Where to go from here

1. Do the chapter exercises you skipped, especially SCD2 (08) and write-audit-publish
   (12). They're common interview topics, too.
2. Run the CI workflow above on your repo.
3. Point the same code at real S3 + AWS Glue with free credits, or at Databricks Free
   Edition for a managed Spark experience.
4. Read the Iceberg spec's "Overview" and the Spark SQL performance tuning guide.

Congratulations: you've built an incremental, tested, orchestrated lakehouse from
scratch. 🎉
