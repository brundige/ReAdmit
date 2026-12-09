# 03 · Spark meets Iceberg

> **Goal:** connect Spark to the catalog and storage, create the medallion
> namespaces, and get hands-on with Iceberg tables: writes, snapshots, time travel
> and schema evolution.

## Concepts

**Spark** is a distributed processing engine. You describe transformations on
DataFrames (or in SQL), and Spark plans and runs them across CPU cores (locally) or
machines (in a cluster). We run in **local mode** (`local[*]` = one process using all
your cores). The exact same code runs on a 100-node cluster later; only the
`master` setting changes.

Spark doesn't know about Iceberg out of the box. We add:

- the **Iceberg runtime jar**: Iceberg's Spark integration
- the **Iceberg AWS bundle**: so Iceberg can read/write `s3://` paths
- a **catalog definition**: "the catalog named `lakehouse` is an Iceberg REST
  catalog at this URL, storing files in this S3 endpoint"
- the **Iceberg SQL extensions**: `MERGE INTO`, `CALL` procedures, etc.

Spark downloads jars from Maven Central on first start using
`spark.jars.packages` and caches them in `~/.ivy2`, so the first run takes a minute
and later runs start fast.

## Steps

### 1. Configuration module

All settings come from environment variables with defaults for your laptop. Inside
Docker (chapter 10) we just set different env vars and nothing else changes.

**`src/lakehouse/config.py`**

```python
"""Central configuration for every job.

Values come from environment variables so the same code runs:
  * on your laptop (PyCharm)      -> talks to services via localhost ports
  * inside the Airflow container  -> talks to services via Docker service names
"""
import os
from dataclasses import dataclass, field

# Name of the Iceberg catalog inside Spark. Tables are addressed as
# lakehouse.<namespace>.<table>, e.g. lakehouse.silver.encounters
CATALOG = "lakehouse"

# The medallion layers (Iceberg "namespaces", similar to schemas/databases)
NAMESPACES = ["bronze", "silver", "gold", "quarantine", "ops"]

# Tables we ingest from the (synthetic) patient-records database, mapped to their primary key
SOURCE_TABLES = {
    "patients": ["patient_id"],
    "encounters": ["encounter_id"],
}

# Real public reference data from CMS (data.cms.gov/provider-data), by dataset id
CMS_DATASETS = {
    "hospitals": "xubh-q36u",  # Hospital General Information (one row per hospital)
    "hrrp": "9n3s-kdb3",       # Hospital Readmissions Reduction Program (hospital x condition)
}


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Settings:
    # Object storage (RustFS, S3-compatible)
    s3_endpoint: str = field(default_factory=lambda: _env("S3_ENDPOINT", "http://localhost:9000"))
    s3_access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "lakeadmin"))
    s3_secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", "lakeadmin-secret"))
    s3_region: str = field(default_factory=lambda: _env("AWS_REGION", "us-east-1"))

    # Iceberg REST catalog
    catalog_uri: str = field(default_factory=lambda: _env("ICEBERG_REST_URI", "http://localhost:8181"))
    warehouse: str = field(default_factory=lambda: _env("ICEBERG_WAREHOUSE", "s3://warehouse/"))

    # Source OLTP database (Postgres) - the synthetic patient-records system
    source_jdbc_url: str = field(
        default_factory=lambda: _env("SOURCE_JDBC_URL", "jdbc:postgresql://localhost:5433/ehr"))
    source_dsn: str = field(
        default_factory=lambda: _env("SOURCE_DSN", "postgresql://ehr:ehr@localhost:5433/ehr"))
    source_user: str = field(default_factory=lambda: _env("SOURCE_USER", "ehr"))
    source_password: str = field(default_factory=lambda: _env("SOURCE_PASSWORD", "ehr"))

    # Landing zone: raw files downloaded from CMS, kept exactly as received
    landing_dir: str = field(default_factory=lambda: _env("LANDING_DIR", os.path.abspath("data/landing")))

    # Trino (serving layer)
    trino_host: str = field(default_factory=lambda: _env("TRINO_HOST", "localhost"))
    trino_port: int = field(default_factory=lambda: int(_env("TRINO_PORT", "8081")))

    # Spark runtime
    spark_master: str = field(default_factory=lambda: _env("SPARK_MASTER", "local[*]"))
    spark_driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "2g"))
    ivy_dir: str = field(default_factory=lambda: _env("SPARK_IVY_DIR", os.path.expanduser("~/.ivy2")))

    # Ingestion: ignore source rows changed in the last N seconds (see chapter 05)
    ingest_lag_seconds: int = field(default_factory=lambda: int(_env("INGEST_LAG_SECONDS", "60")))


settings = Settings()
```

Notes:

- `field(default_factory=lambda: ...)` reads the environment when `Settings()` is
  created, not when Python first parses the class.
- `SOURCE_TABLES` maps each source table to its primary key. Every later step loops
  over this dict, so adding a table later is a one-line change.

### 2. The SparkSession factory

**`src/lakehouse/spark.py`**

```python
"""Builds a SparkSession wired to the Iceberg REST catalog and S3 storage."""
from pyspark.sql import SparkSession

from lakehouse.config import CATALOG, settings

ICEBERG_VERSION = "1.12.0"

# Maven packages Spark downloads on first start (cached in settings.ivy_dir)
PACKAGES = [
    # Iceberg integration for Spark 4.1 / Scala 2.13
    f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION}",
    # AWS SDK bundle so Iceberg can read/write s3:// paths (S3FileIO)
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
    # JDBC driver for reading the Postgres source database
    "org.postgresql:postgresql:42.7.4",
]

# Newer AWS SDKs send extra checksum headers by default. Some S3-compatible
# servers reject them, so only send checksums when an operation requires it.
_JAVA_OPTS = "-Daws.requestChecksumCalculation=when_required -Daws.responseChecksumValidation=when_required"


def get_spark(app_name: str) -> SparkSession:
    cat = f"spark.sql.catalog.{CATALOG}"
    builder = (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        # --- dependencies -------------------------------------------------
        .config("spark.jars.packages", ",".join(PACKAGES))
        .config("spark.jars.ivy", settings.ivy_dir)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.driver.extraJavaOptions", _JAVA_OPTS)
        # --- Iceberg ------------------------------------------------------
        # Enables Iceberg SQL: MERGE INTO, CALL procedures, ALTER TABLE ... etc.
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(cat, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{cat}.type", "rest")
        .config(f"{cat}.uri", settings.catalog_uri)
        .config(f"{cat}.warehouse", settings.warehouse)
        .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{cat}.s3.endpoint", settings.s3_endpoint)
        .config(f"{cat}.s3.path-style-access", "true")
        .config(f"{cat}.s3.access-key-id", settings.s3_access_key)
        .config(f"{cat}.s3.secret-access-key", settings.s3_secret_key)
        .config(f"{cat}.client.region", settings.s3_region)
        # Make "lakehouse" the default catalog so we can write silver.encounters
        .config("spark.sql.defaultCatalog", CATALOG)
        # --- sensible defaults for a single machine ----------------------
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
```

The settings that matter most:

| Setting | Why |
|---|---|
| `spark.sql.catalog.lakehouse.*` | Registers the Iceberg catalog named `lakehouse` |
| `...type = rest`, `...uri` | It's a REST catalog at `localhost:8181` |
| `...io-impl = S3FileIO` | Iceberg's own S3 client reads/writes data and metadata files |
| `...s3.endpoint`, `...s3.path-style-access` | Point that client at RustFS instead of AWS |
| `spark.sql.defaultCatalog = lakehouse` | Lets you write `silver.encounters` instead of `lakehouse.silver.encounters` |
| `spark.sql.session.timeZone = UTC` | Timestamps are interpreted and displayed in UTC, never your laptop's zone |
| `spark.sql.shuffle.partitions = 8` | The default (200) is tuned for clusters; on a laptop it creates hundreds of tiny tasks |

### 3. Table helpers

Small functions you'll use in every layer. Read them now; each will make more sense
as you use it.

**`src/lakehouse/ops/tables.py`**

```python
"""Small helpers for writing Iceberg tables."""
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import CATALOG


def table_exists(spark: SparkSession, name: str) -> bool:
    return spark.catalog.tableExists(f"{CATALOG}.{name}")


def append(df: DataFrame, name: str, partition_by: list[Column] | None = None) -> None:
    """Append rows; create the table (with optional partitioning) on first use."""
    if table_exists(df.sparkSession, name):
        df.writeTo(name).append()
    else:
        writer = df.writeTo(name).using("iceberg")
        if partition_by:
            writer = writer.partitionedBy(*partition_by)
        writer.create()


def merge_upsert(df: DataFrame, name: str, keys: list[str],
                 version_col: str = "updated_at",
                 partition_by: list[Column] | None = None) -> None:
    """Upsert rows into an Iceberg table with MERGE INTO.

    * New keys are inserted.
    * Existing keys are updated only if the incoming row is at least as new
      (version_col >=), so replaying old data can never overwrite newer data.
    """
    spark = df.sparkSession
    if not table_exists(spark, name):
        append(df, name, partition_by)
        return

    df.createOrReplaceTempView("_staged")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"""
        MERGE INTO {name} t
        USING _staged s
        ON {on}
        WHEN MATCHED AND s.{version_col} >= t.{version_col} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def replace(df: DataFrame, name: str, partition_by: list[Column] | None = None) -> None:
    """Atomically replace a whole table (readers never see a half-written table)."""
    writer = df.writeTo(name).using("iceberg")
    if partition_by:
        writer = writer.partitionedBy(*partition_by)
    writer.createOrReplace()


def max_as_string(df: DataFrame, col: str) -> str | None:
    """max(col) formatted as a UTC string, or None if df is empty."""
    row = df.agg(F.date_format(F.max(col), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("m")).first()
    return row["m"] if row else None
```

- **`append`** creates the table on first write. `writeTo(...).create()` uses the
  DataFrame's schema, so you don't hand-write `CREATE TABLE` statements for data
  tables.
- **`merge_upsert`** is the heart of idempotency. The guard
  `WHEN MATCHED AND s.updated_at >= t.updated_at` means replaying an *older* version
  of a row can never overwrite a newer one.
- **`replace`** uses `createOrReplace()`, which Iceberg executes as **one atomic
  commit**. Readers see either the old table or the new one, never an empty or
  partial table.

### 4. Bootstrap the namespaces

**`src/lakehouse/jobs/bootstrap.py`**

```python
"""Create the lakehouse namespaces (bronze, silver, ...). Safe to run many times.

Run:  python -m lakehouse.jobs.bootstrap
"""
from lakehouse.config import NAMESPACES
from lakehouse.spark import get_spark


def main() -> None:
    spark = get_spark("bootstrap")
    for ns in NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
        print(f"namespace ready: {ns}")
    spark.sql("SHOW NAMESPACES").show()
    spark.stop()


if __name__ == "__main__":
    main()
```

Run it (Module name `lakehouse.jobs.bootstrap` in a PyCharm run configuration, or):

```bash
$ python -m lakehouse.jobs.bootstrap
```

The first run downloads jars (a minute or two). You should see the five namespaces.

```bash
$ curl -s http://localhost:8181/v1/namespaces
```

### 5. Explore Iceberg interactively

Open **Tools → Python or Debug Console** in PyCharm (with `src` marked as a source
root, `lakehouse` imports work) and follow along. Run each block and read the output.

```python
from lakehouse.spark import get_spark
spark = get_spark("playground")

# A throwaway namespace for experiments
spark.sql("CREATE NAMESPACE IF NOT EXISTS playground")
spark.sql("""
  CREATE TABLE playground.people (id BIGINT, name STRING, city STRING)
  USING iceberg
""")
spark.sql("INSERT INTO playground.people VALUES (1,'Ana','Lisbon'), (2,'Ben','Oslo')")
spark.sql("INSERT INTO playground.people VALUES (3,'Chen','Seoul')")
spark.table("playground.people").show()
```

**Snapshots.** Every commit created one:

```python
spark.sql("SELECT snapshot_id, committed_at, operation FROM playground.people.snapshots").show(truncate=False)
```

**Row-level changes** (impossible with plain Parquet):

```python
spark.sql("UPDATE playground.people SET city = 'Porto' WHERE id = 1")
spark.sql("DELETE FROM playground.people WHERE id = 2")
spark.sql("""
  MERGE INTO playground.people t
  USING (SELECT 3 AS id, 'Chen' AS name, 'Busan' AS city
         UNION ALL SELECT 4, 'Dara', 'Nairobi') s
  ON t.id = s.id
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")
spark.table("playground.people").show()
```

**Time travel.** Read the table as of its first snapshot:

```python
first = spark.sql("SELECT min(snapshot_id) AS s FROM playground.people.snapshots").first()["s"]
spark.sql(f"SELECT * FROM playground.people VERSION AS OF {first}").show()
```

**Schema evolution.** Adding a column is a metadata-only change; no files are
rewritten:

```python
spark.sql("ALTER TABLE playground.people ADD COLUMN email STRING")
spark.table("playground.people").printSchema()
```

**Look at the files.** In the RustFS console (http://localhost:9001) browse
`warehouse/playground/people*/`. You'll find `data/` (Parquet) and `metadata/`
(JSON + Avro). Count the `*.metadata.json` files: one per commit.

**Metadata tables** let you inspect all this with SQL:

```python
spark.sql("SELECT file_path, record_count FROM playground.people.files").show(truncate=False)
spark.sql("SELECT * FROM playground.people.history").show(truncate=False)
```

Clean up:

```python
spark.sql("DROP TABLE playground.people PURGE")
spark.sql("DROP NAMESPACE playground")
spark.stop()
```

`PURGE` deletes the data files too; without it, only the catalog entry is removed.

## Checkpoint

- `bootstrap` printed `bronze, gold, ops, quarantine, silver`.
- You saw several snapshots, read an old one with `VERSION AS OF`, and found the
  Parquet and metadata files in RustFS.

## Exercises

1. After the `UPDATE`, look at `.files`. Did Iceberg rewrite the whole file or add a
   *delete file*? (Look up "copy-on-write vs merge-on-read" in the Iceberg docs.)
2. Try `SELECT * FROM playground.people TIMESTAMP AS OF '<a time between commits>'`.

```bash
$ git add -A && git commit -m "Spark + Iceberg"
```

Next: [04 · The source system →](04-source-system.md)
