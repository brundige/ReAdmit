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