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

-- worst performers: our rate vs CMS, hospitals with enough volume
SELECT facility_name, state, condition,
       sum(index_stays)                                              AS stays,
       round(100.0 * sum(readmissions_30d) / sum(index_stays), 1)    AS our_rate,
       round(avg(cms_predicted_rate), 1)                             AS cms_predicted
FROM gold.mart_readmissions
GROUP BY 1, 2, 3
HAVING sum(index_stays) >= 30
ORDER BY our_rate DESC
LIMIT 10;

-- Iceberg metadata works here too
SELECT snapshot_id, committed_at, operation
FROM silver."encounters$snapshots" ORDER BY committed_at;

-- time travel in Trino syntax: paste the oldest snapshot_id from above
SELECT count(*) FROM silver.encounters FOR VERSION AS OF 1234567890123456789;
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
        SELECT count(*)                                                AS rows,
               max(as_of_date)                                         AS as_of,
               round(100.0 * sum(readmissions_30d) / sum(index_stays), 2) AS overall_rate
        FROM mart_readmissions
    """)
    rows, as_of, overall_rate = cur.fetchone()
    print(f"[serving] mart_readmissions rows={rows} as_of={as_of} overall_rate={overall_rate}%")
    if not rows:
        sys.exit("[serving] mart is empty - dashboards would show nothing")


if __name__ == "__main__":
    main()
```

```bash
$ python -m lakehouse.jobs.verify_serving
[serving] mart_readmissions rows=3412 as_of=2026-12-09 overall_rate=17.84%
```

## Checkpoint

- `SHOW TABLES FROM gold` in Trino lists the six gold tables.
- `verify_serving` prints a non-zero row count.
- Run another manual cycle (generator → bronze → silver → gold), re-run the Trino
  query: Trino sees the new data instantly.

## Exercises

1. Run the "worst performers" query in Spark and in Trino and time both. Why is Trino
   faster for this, and when would Spark win?
2. Write a Trino query that finds hospitals where **our** rate and CMS's **excess
   readmission ratio** disagree (ours below the national average for the condition,
   but CMS says ERR > 1). What could explain a disagreement?

```bash
$ git add -A && git commit -m "Trino serving"
```

Next: [10 · Orchestration with Airflow →](10-orchestration-airflow.md)
