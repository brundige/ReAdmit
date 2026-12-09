# 05 · Bronze: ingestion

> **Goal:** land both sources in append-only bronze tables, on every run, without
> missing or endlessly re-reading data. You'll build the two most common ingestion
> patterns: **incremental database extracts** and **file snapshots**.

## Concepts

### Bronze rules

1. **Store what the source said, untouched.** If the EHR says `"  CHF "` or CMS says
   `"Not Available"`, bronze says exactly that.
2. **Append-only.** Each change or snapshot is new rows. Bronze becomes the history
   of everything you observed: your safety net, from which silver and gold can always
   be rebuilt.
3. **Add metadata:** when it arrived (`_ingested_at`), which run (`_batch_id`), from
   where (`_source` / `_source_file`), which version (`_source_version`).

### Two patterns

| | EHR database | CMS files |
|---|---|---|
| Shape | Rows change in place (`admitted` → `discharged`) | Full snapshot per release |
| "What's new?" | Rows with `updated_at` > watermark | Versions in the landing zone newer than the last loaded |
| Bronze gets | One row per *change* | One full copy per *version* |
| Watermark | Max `updated_at` loaded | Last version date loaded |

Both use the same idea, a **watermark** stored in `ops.watermarks`, and the same
guarantee: **at-least-once**. A crash can cause a duplicate, never a gap. Silver
deals with duplicates; missing data would be far worse.

### Watermarks for the database

```text
run 1: watermark=1970-01-01  → read rows updated in (1970,     10:00] → watermark=09:59:58
run 2: watermark=09:59:58    → read rows updated in (09:59:58, 10:30] → watermark=10:29:41
```

Two subtleties, both handled in the code:

**1. The in-flight transaction problem.** Postgres's `now()` is the *start* time of a
transaction. A generator tick that starts at 10:00:00 and commits at 10:00:05 writes
`updated_at = 10:00:00`. If we read at 10:00:02 we don't see it (not committed yet),
and next time we ask for `> 10:00:02`, so it's skipped forever. Fix: only read up to
`now() - lag` (60 s by default). Rows from the last minute wait for the next run.

**2. Failure between steps.** We (a) append to bronze, then (b) save the watermark. A
crash between (a) and (b) means the next run re-reads and re-appends the same rows.
Duplicates in bronze are fine: silver deduplicates (chapter 06).

Timestamps are passed around as **UTC strings**: PySpark converts *naive* Python
`datetime` objects using your machine's local timezone, a classic source of
"off by five hours" bugs.

## Part 1 · The EHR database (JDBC)

### Watermark helpers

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

### The ingestion job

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
        .withColumn("_source", F.lit(f"postgres.ehr.public.{table}"))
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
3. `.cache()`: `changes` is used three times (count, write, max). Without caching,
   Spark would query Postgres three times, and could get different answers while the
   simulator is running.
4. `tables.append(..., partition_by=[partitioning.days("_ingested_at")])`: Iceberg's
   *hidden partitioning* lets queries filtering on `_ingested_at` skip irrelevant
   files automatically.
5. `set_watermark`: move forward to the max `updated_at` *actually loaded* (not
   "now"), so nothing between the last row and "now" can be skipped.

> For big tables you'd add `partitionColumn`, `lowerBound`, `upperBound` and
> `numPartitions` to the JDBC read so Spark pulls with several parallel connections.

Run it (the stack from chapters 02–04 must be up):

```bash
$ python -m lakehouse.jobs.ingest_bronze
[bronze] patients: +21043 rows, watermark 1970-01-01 00:00:00.000000 -> 2026-12-09 19:02:11.482113
[bronze] encounters: +30115 rows, watermark 1970-01-01 00:00:00.000000 -> 2026-12-09 19:02:14.109334
```

Run it again **immediately**: `no changes`. Then:

```bash
$ python -m lakehouse.source.generator --ticks 3
# wait ~60 seconds (the lag), then
$ python -m lakehouse.jobs.ingest_bronze
```

Only the new changes come in, including **updates** to encounters that were
already ingested as `admitted` and are now `discharged`.

## Part 2 · The CMS files (landing zone → bronze)

### Design

The downloader (chapter 04) and the loader are **separate steps**:

```mermaid
flowchart LR
    API[CMS metastore API] -->|lakehouse.source.cms| L[landing zone<br/>raw CSV + _metadata.json]
    L -->|lakehouse.jobs.ingest_cms| B[bronze.cms_hospitals<br/>bronze.cms_hrrp]
```

Why not download straight into Spark? Decoupling means a Spark failure never
re-downloads, a download failure never leaves half a table, and you can re-load
bronze from the landing zone at any time without touching the CMS API.

**Everything is read as text** (`inferSchema=false`). Schema inference would turn
`010001` into the number `10001` and choke on `N/A` in numeric columns. Bronze keeps
the exact characters; silver decides types.

**Column names are normalised** (`City/Town` → `city_town`). Iceberg allows spaces in
names, but every downstream SQL query would need back-quotes.

**Each version is its own partition** (`_source_version`), so "give me the
2026-10-26 snapshot" reads only those files.

**`src/lakehouse/jobs/ingest_cms.py`**

```python
"""Bronze ingestion for CMS files: landing zone -> bronze.cms_<dataset>.

CMS publishes *full snapshots*: every file contains every hospital. So each
new file becomes a new snapshot in bronze, tagged with its version date
(_source_version). Old snapshots stay, so you can compare, say, a hospital's
star rating across quarters.

Steps per dataset:
  1. list the versions in the landing zone (written by lakehouse.source.cms)
  2. skip versions at or before the watermark (already loaded)
  3. read the CSV with every column as STRING (keeps '010001' and 'N/A' intact)
  4. normalise column names ('City/Town' -> city_town) and add metadata
  5. append, then move the watermark to that version

Run:  python -m lakehouse.jobs.ingest_cms
"""
import re
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import CMS_DATASETS
from lakehouse.ops import tables, watermarks
from lakehouse.source import cms
from lakehouse.spark import get_spark

PIPELINE = "bronze"


def normalize_columns(df: DataFrame) -> DataFrame:
    """Make column names SQL-friendly: lower_snake_case, no spaces or slashes."""
    def clean(name: str) -> str:
        return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()
    return df.toDF(*[clean(c) for c in df.columns])


def read_snapshot(spark: SparkSession, csv_path: str) -> DataFrame:
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")   # everything as text: bronze stores what CMS sent
        .option("encoding", "UTF-8")
        .option("multiLine", "true")      # tolerate line breaks inside quoted fields
        .option("escape", '"')
        .csv(csv_path)
    )


def ingest_dataset(spark: SparkSession, dataset: str, batch_id: str) -> int:
    entity = f"cms_{dataset}"
    loaded_up_to = watermarks.get_watermark(spark, PIPELINE, entity)[:10]  # 'YYYY-MM-DD'
    pending = [v for v in cms.landed_snapshots(dataset) if v > loaded_up_to]
    if not pending:
        print(f"[bronze] {entity}: no new CMS version (latest loaded {loaded_up_to})")
        return 0

    total = 0
    for version in pending:
        csv_file = next(cms.snapshot_dir(dataset, version).glob("*.csv"))
        df = (
            normalize_columns(read_snapshot(spark, str(csv_file)))
            .withColumn("_source_version", F.lit(version))
            .withColumn("_source_file", F.lit(csv_file.name))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_batch_id", F.lit(batch_id))
        )
        count = df.count()
        tables.append(df, f"bronze.{entity}", partition_by=[F.col("_source_version")])
        watermarks.set_watermark(spark, PIPELINE, entity, f"{version} 00:00:00.000000")
        print(f"[bronze] {entity}: loaded version {version} ({count} rows) from {csv_file.name}")
        total += count
    return total


def main() -> None:
    spark = get_spark("ingest_cms")
    watermarks.ensure_table(spark)
    batch_id = str(uuid.uuid4())
    for dataset in CMS_DATASETS:
        ingest_dataset(spark, dataset, batch_id)
    spark.stop()


if __name__ == "__main__":
    main()
```

### Run it

```bash
$ python -m lakehouse.jobs.ingest_cms
[bronze] cms_hospitals: loaded version 2026-10-26 (5426 rows) from Hospital_General_Information_2.csv
[bronze] cms_hrrp: loaded version 2026-01-26 (18510 rows) from FY_2026_Hospital_...csv
```

Run it again: nothing to load. To see versioning in action, pretend CMS published
a new release today: register a copy of the file (`--file` without `--modified`
uses today's date as the version):

```bash
$ cp data/landing/cms/hospitals/*/Hospital_General_Information*.csv /tmp/hospitals.csv
$ python -m lakehouse.source.cms --dataset hospitals --file /tmp/hospitals.csv
$ python -m lakehouse.jobs.ingest_cms        # loads the "new" version as a second snapshot
```

Bronze now holds two snapshots of the hospital list. (Don't use a *future* date for
`--modified`: the watermark would jump past real CMS releases still to come.)

## Inspect bronze

In the Python console:

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")

spark.sql("SELECT * FROM ops.watermarks").show(truncate=False)

# one encounter, several versions: the history bronze keeps
spark.sql("""
  SELECT encounter_id, status, admit_ts, discharge_ts, updated_at, _batch_id
  FROM bronze.encounters
  WHERE encounter_id IN (SELECT encounter_id FROM bronze.encounters
                         GROUP BY encounter_id HAVING count(*) > 1)
  ORDER BY encounter_id, updated_at
""").show(10, truncate=False)

# CMS snapshots, still raw text
spark.sql("SELECT _source_version, count(*) FROM bronze.cms_hospitals GROUP BY 1").show()
spark.sql("""
  SELECT facility_id, measure_name, number_of_readmissions, predicted_readmission_rate
  FROM bronze.cms_hrrp WHERE number_of_readmissions = 'Too Few to Report' LIMIT 5
""").show(truncate=False)

# runs = snapshots
spark.sql("SELECT committed_at, summary['added-records'] AS added FROM bronze.encounters.snapshots")\
     .show(truncate=False)
```

## Checkpoint

- `bronze.patients`, `bronze.encounters`, `bronze.cms_hospitals`, `bronze.cms_hrrp`
  and `ops.watermarks` exist.
- A second run of either job without new data loads nothing.
- You found an encounter with an `admitted` and a `discharged` version.
- `facility_id` in `bronze.cms_hospitals` still has its leading zeros.

## Exercises

1. Set `INGEST_LAG_SECONDS=0` in the run configuration and reason about when that
   would lose data. Put it back.
2. Simulate a crash: add `raise RuntimeError("boom")` just before
   `watermarks.set_watermark(...)` in `ingest_bronze.py`, run, remove it, run again.
   Count duplicate `(encounter_id, updated_at)` pairs. Chapter 06 makes them harmless.
3. What *can't* the watermark approach see? (Hint: `DELETE FROM encounters …`, an
   "entered in error" record.) Chapter 14 fixes it.
4. CMS sometimes adds a column in a new release. What would `tables.append` do?
   (Chapter 12 § Schema changes.)

```bash
$ git add -A && git commit -m "Bronze ingestion"
```

Next: [06 · Silver: cleaning →](06-silver-cleaning.md)
