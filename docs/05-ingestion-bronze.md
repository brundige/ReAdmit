# 05 · Bronze: incremental ingestion

> **Goal:** copy new and changed source rows into append-only bronze tables, on
> every run, without missing or endlessly re-reading data.

## Concepts

### Bronze rules

1. **Store what the source said, untouched.** No cleaning, no type fixing. If the
   source sent `" Pending"`, bronze says `" Pending"`.
2. **Append-only.** Each change is a new row. Bronze becomes a history of every
   version you observed, which is your safety net: silver and gold can always be
   rebuilt from it.
3. **Add metadata.** When it arrived (`_ingested_at`), which run (`_batch_id`),
   from where (`_source`). Invaluable when debugging.

### Watermarks

A **watermark** is the highest `updated_at` you've already ingested. Each run asks
the source for rows changed after it, then moves the watermark forward:

```text
run 1: watermark=1970-01-01  → read rows updated in (1970,   10:00] → watermark=09:59:58
run 2: watermark=09:59:58    → read rows updated in (09:59:58, 10:30] → watermark=10:29:41
```

Two subtleties, both handled in the code:

**1. The in-flight transaction problem.** Postgres's `now()` is the *start* time of
a transaction. A transaction that starts at 10:00:00 and commits at 10:00:05 writes
`updated_at = 10:00:00`. If we read at 10:00:02 we don't see it (not committed yet),
and next time we ask for `> 10:00:02`, so it's skipped forever. Fix: only read up to
`now() - lag` (60 s by default). Rows in the last minute are left for the next run.

**2. Failure between steps.** We (a) append to bronze then (b) save the watermark.
If the job dies between (a) and (b), the next run re-reads the same rows and appends
them again. That's **at-least-once** delivery: bronze may contain duplicates, never
gaps. That's the right trade-off, because silver deduplicates (chapter 06). Missing
data is far worse than duplicate data.

### Where watermarks live

In an Iceberg table, `ops.watermarks`, so they're versioned and queryable like
everything else. Timestamps are passed around as **UTC strings**: PySpark converts
*naive* Python `datetime` objects using your machine's local timezone, a classic
source of "off by five hours" bugs.

## Steps

### 1. Watermark helpers

**`src/lakehouse/ops/watermarks.py`**

```python
"""Watermarks: remember how far each pipeline step has processed.

A watermark is just "the highest timestamp I have already handled" for a
(pipeline, entity) pair, stored in the Iceberg table ops.watermarks.

Timestamps travel as UTC strings ("2026-12-09 14:03:11.123456") so that
Python never has to guess a timezone.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TABLE = "ops.watermarks"
TS_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSS"
EPOCH = "1970-01-01 00:00:00.000000"


def ensure_table(spark: SparkSession) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TABLE} (
            pipeline   STRING,
            entity     STRING,
            watermark  TIMESTAMP,
            updated_at TIMESTAMP
        ) USING iceberg
    """)


def get_watermark(spark: SparkSession, pipeline: str, entity: str) -> str:
    """Return the stored watermark as a UTC string, or the epoch if none."""
    rows = (
        spark.table(TABLE)
        .where((F.col("pipeline") == pipeline) & (F.col("entity") == entity))
        .select(F.date_format("watermark", TS_FORMAT).alias("wm"))
        .collect()
    )
    return rows[0]["wm"] if rows else EPOCH


def set_watermark(spark: SparkSession, pipeline: str, entity: str, value: str) -> None:
    """Upsert the watermark for (pipeline, entity)."""
    spark.createDataFrame(
        [(pipeline, entity, value)], "pipeline string, entity string, wm string"
    ).createOrReplaceTempView("_new_watermark")
    spark.sql(f"""
        MERGE INTO {TABLE} t
        USING (SELECT pipeline, entity, CAST(wm AS TIMESTAMP) AS watermark
               FROM _new_watermark) s
        ON t.pipeline = s.pipeline AND t.entity = s.entity
        WHEN MATCHED THEN UPDATE SET t.watermark = s.watermark, t.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (pipeline, entity, watermark, updated_at)
             VALUES (s.pipeline, s.entity, s.watermark, current_timestamp())
    """)
```

### 2. The ingestion job

**`src/lakehouse/jobs/ingest_bronze.py`**

```python
"""Bronze ingestion: copy new/changed rows from the source DB into Iceberg.

For each source table:
  1. read the last watermark (highest updated_at already ingested)
  2. pull rows with  watermark < updated_at <= now() - lag  over JDBC
  3. append them, untouched, to bronze.<table> plus metadata columns
  4. move the watermark to the max updated_at we just loaded

Run:  python -m lakehouse.jobs.ingest_bronze
"""
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning

from lakehouse.config import SOURCE_TABLES, settings
from lakehouse.ops import tables, watermarks
from lakehouse.spark import get_spark

PIPELINE = "bronze"


def upper_bound(spark: SparkSession) -> str:
    """Now minus a safety lag, as a UTC string.

    Rows written by a transaction that started before we read but commits
    after can carry an updated_at *older* than our read time. Skipping the
    most recent N seconds gives those transactions time to commit; they are
    picked up by the next run instead of being missed forever.
    """
    lag = settings.ingest_lag_seconds
    return spark.sql(
        f"SELECT date_format(current_timestamp() - INTERVAL {lag} SECONDS, "
        f"'{watermarks.TS_FORMAT}') AS ub"
    ).first()["ub"]


def read_changes(spark: SparkSession, table: str, low: str, high: str) -> DataFrame:
    query = (
        f"SELECT * FROM public.{table} "
        f"WHERE updated_at > TIMESTAMPTZ '{low}+00' "
        f"AND updated_at <= TIMESTAMPTZ '{high}+00'"
    )
    return (
        spark.read.format("jdbc")
        .option("url", settings.source_jdbc_url)
        .option("driver", "org.postgresql.Driver")
        .option("user", settings.source_user)
        .option("password", settings.source_password)
        .option("query", query)
        .option("fetchsize", "10000")
        .load()
    )


def add_metadata(df: DataFrame, table: str, batch_id: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source", F.lit(f"postgres.shop.public.{table}"))
    )


def ingest_table(spark: SparkSession, table: str, high: str, batch_id: str) -> int:
    low = watermarks.get_watermark(spark, PIPELINE, table)
    changes = read_changes(spark, table, low, high).cache()
    count = changes.count()
    if count == 0:
        print(f"[bronze] {table}: no changes since {low}")
        changes.unpersist()
        return 0

    tables.append(
        add_metadata(changes, table, batch_id),
        f"bronze.{table}",
        partition_by=[partitioning.days("_ingested_at")],
    )
    new_wm = tables.max_as_string(changes, "updated_at")
    watermarks.set_watermark(spark, PIPELINE, table, new_wm)
    changes.unpersist()
    print(f"[bronze] {table}: +{count} rows, watermark {low} -> {new_wm}")
    return count


def main() -> None:
    spark = get_spark("ingest_bronze")
    watermarks.ensure_table(spark)
    batch_id = str(uuid.uuid4())
    high = upper_bound(spark)
    total = sum(ingest_table(spark, t, high, batch_id) for t in SOURCE_TABLES)
    print(f"[bronze] batch {batch_id} done, {total} rows total")
    spark.stop()


if __name__ == "__main__":
    main()
```

Walk through `ingest_table`:

1. `get_watermark`: where did we stop last time?
2. `read_changes`: Spark's JDBC source runs our query on Postgres. The
   `TIMESTAMPTZ '…+00'` literal makes the timezone explicit.
3. `.cache()`: we use `changes` three times (count, write, max). Without caching,
   Spark would query Postgres three times, and could get different answers if the
   generator is running.
4. `tables.append(..., partition_by=[partitioning.days("_ingested_at")])`: the
   table is partitioned by ingestion day. Iceberg's *hidden partitioning* means
   queries filtering on `_ingested_at` skip irrelevant files automatically.
5. `set_watermark`: move forward to the max `updated_at` *actually loaded* (not
   "now"), so nothing between the last row and "now" can be skipped.

> For big tables you'd add `partitionColumn`, `lowerBound`, `upperBound` and
> `numPartitions` to the JDBC read so Spark pulls with several parallel connections.
> Our tables are small, so one connection is fine.

### 3. Run it

Make sure the stack from chapters 02–04 is up, then:

```bash
$ python -m lakehouse.jobs.ingest_bronze
```

Expected output, roughly:

```text
[bronze] customers: +61 rows, watermark 1970-01-01 00:00:00.000000 -> 2026-12-09 15:02:11.482113
[bronze] products: +27 rows, ...
[bronze] orders: +190 rows, ...
[bronze] order_items: +471 rows, ...
```

Run it again **immediately**: every table says `no changes`. Then:

```bash
$ python -m lakehouse.source.generator --ticks 5
# wait ~60 seconds (the lag), then
$ python -m lakehouse.jobs.ingest_bronze
```

Only the new changes are ingested.

### 4. Inspect bronze

In the Python console:

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")

spark.sql("SELECT * FROM ops.watermarks").show(truncate=False)

# one order, many versions: the history bronze keeps
spark.sql("""
  SELECT order_id, status, updated_at, _ingested_at, _batch_id
  FROM bronze.orders
  WHERE order_id IN (SELECT order_id FROM bronze.orders GROUP BY order_id HAVING count(*) > 1)
  ORDER BY order_id, updated_at
""").show(20, truncate=False)

# runs = snapshots
spark.sql("SELECT committed_at, summary['added-records'] AS added FROM bronze.orders.snapshots").show(truncate=False)
```

## Checkpoint

- Five tables: `bronze.customers/products/orders/order_items` and `ops.watermarks`.
- A second run without new source changes ingests nothing.
- You found an order with several versions in bronze.

## Exercises

1. Set `INGEST_LAG_SECONDS=0` in the run configuration and reason about when that
   would lose data. Put it back.
2. Simulate a crash: add `raise RuntimeError("boom")` just before
   `watermarks.set_watermark(...)`, run, remove it, run again. Count duplicate
   `(order_id, updated_at)` pairs in `bronze.orders`. Chapter 06 will make them
   harmless.
3. What *can't* this approach see? (Hint: `DELETE FROM orders WHERE …`.)

```bash
$ git add -A && git commit -m "Bronze ingestion"
```

Next: [06 · Silver: cleaning →](06-silver-cleaning.md)
