# 09 · Serving with Trino

> **Goal:** query the lakehouse with a second engine built for interactive SQL, the
> one your dashboards will use.

## Concepts

Spark is great at heavy batch work, but starting a Spark job takes seconds and it
isn't designed for many small concurrent queries. Dashboards fire dozens of small
queries every time someone opens a page.

**Trino** is a distributed SQL engine built for exactly that: long-running servers,
fast startup, high concurrency. Because both engines use the **same Iceberg catalog**,
Trino sees Spark's tables the moment they're committed, with no copying or exporting.
This is the lakehouse payoff: one copy of the data, the best engine for each job.

```mermaid
flowchart LR
    Spark -- writes --> Iceberg[(Iceberg tables)]
    Trino -- reads --> Iceberg
    Superset -- SQL --> Trino
```

## Steps

### 1. Trino catalog file

A Trino *catalog* is a properties file per data source. Ours points at the same REST
catalog and storage as Spark:

**`infra/trino/catalog/lakehouse.properties`**

```properties
# Trino catalog "lakehouse" -> the same Iceberg tables Spark writes.
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://iceberg-rest:8181
iceberg.rest-catalog.warehouse=s3://warehouse/

# Object storage (RustFS). On Trino 480 and older this property is
# named fs.native-s3.enabled instead.
fs.s3.enabled=true
s3.endpoint=http://rustfs:9000
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${ENV:S3_ACCESS_KEY}
s3.aws-secret-key=${ENV:S3_SECRET_KEY}
```

`${ENV:S3_ACCESS_KEY}` reads an environment variable, so secrets stay out of the file.

### 2. Add the service

```yaml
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
```

Port 8081 on your machine because Airflow will take 8080.

```bash
$ docker compose up -d trino
$ docker compose logs -f trino     # wait for "SERVER STARTED", then Ctrl+C
```

### 3. Query with the Trino CLI

The image includes a CLI:

```bash
$ docker compose exec trino trino --catalog lakehouse
```

```sql
SHOW SCHEMAS;
SHOW TABLES FROM gold;

SELECT order_date, sum(revenue) AS revenue
FROM gold.mart_daily_sales
GROUP BY 1 ORDER BY 1 DESC;

-- Iceberg metadata works here too
SELECT snapshot_id, committed_at, operation
FROM silver."orders$snapshots" ORDER BY committed_at;

-- time travel in Trino syntax: paste the oldest snapshot_id from above
SELECT count(*) FROM silver.orders FOR VERSION AS OF 1234567890123456789;
quit
```

The Trino web UI at http://localhost:8081 (log in with any username) shows running
and finished queries, which is handy for spotting slow dashboard queries later.

### 4. A serving check for the pipeline

The last step of every pipeline run will prove the serving layer works: if Trino
can't read fresh gold data, dashboards are broken even if Spark succeeded.

**`src/lakehouse/jobs/verify_serving.py`**

```python
"""Check that the serving layer (Trino) sees fresh gold data.

This is the last task of every pipeline run: if Trino can't read the mart,
dashboards are broken even though Spark succeeded.

Run:  python -m lakehouse.jobs.verify_serving
"""
import sys

import trino

from lakehouse.config import settings


def main() -> None:
    conn = trino.dbapi.connect(
        host=settings.trino_host, port=settings.trino_port,
        user="pipeline", catalog="lakehouse", schema="gold",
    )
    cur = conn.cursor()
    cur.execute("""
        SELECT count(*)                         AS rows,
               max(order_date)                  AS latest_day,
               sum(revenue)                     AS total_revenue
        FROM mart_daily_sales
    """)
    rows, latest_day, total_revenue = cur.fetchone()
    print(f"[serving] mart_daily_sales rows={rows} latest_day={latest_day} revenue={total_revenue}")
    if not rows:
        sys.exit("[serving] mart is empty - dashboards would show nothing")


if __name__ == "__main__":
    main()
```

```bash
$ python -m lakehouse.jobs.verify_serving
[serving] mart_daily_sales rows=37 latest_day=2026-12-09 revenue=48211.53
```

## Checkpoint

- `SHOW TABLES FROM gold` in Trino lists the five gold tables.
- `verify_serving` prints a non-zero row count.
- Run another manual cycle (generator → bronze → silver → gold), re-run the Trino
  query: Trino sees the new data instantly.

## Exercise

Run the same revenue-by-category query in Spark and in Trino and time both. Why is
Trino faster for this, and when would Spark win?

```bash
$ git add -A && git commit -m "Trino serving"
```

Next: [10 · Orchestration with Airflow →](10-orchestration-airflow.md)
