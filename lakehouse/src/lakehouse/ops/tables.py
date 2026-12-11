"""small helpers for writing Iceberg tables"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import CATALOG


# table exists
def table_exists(spark: SparkSession, name: str) -> bool:
    return spark.catalog.tableExists(f"{CATALOG}.{name}")


# append - appends data if table exists , else creates table
def append(df: DataFrame, name: str, partition_by: list[Column] | None = None) -> None:
    if table_exists(df.sparkSession, name):
        df.writeTo(name).append()
    else:
        writer = df.writeTo(name).using("iceberg")
        if partition_by:
            writer = writer.partitionedBy(*partition_by)
        writer.create()


# merge upsert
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

    # localCheckpoint() materialises the batch and cuts its lineage: on Spark 4.1 a
    # temp view over a DataFrame read from an Iceberg table keeps a TableReference
    # that Iceberg's MERGE rewrite can't plan ("No plan for TableReference").
    df.localCheckpoint().createOrReplaceTempView("_staged")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"""
        MERGE INTO {name} t
        USING _staged s
        ON {on}
        WHEN MATCHED AND s.{version_col} >= t.{version_col} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


# replace
def replace(df: DataFrame, name: str, partition_by: list[Column] | None = None) -> None:
    """Atomically replace a whole table (readers never see a half-written table)."""
    writer = df.writeTo(name).using("iceberg")
    if partition_by:
        writer = writer.partitionedBy(*partition_by)
    writer.createOrReplace()

# max as string
def max_as_string(df: DataFrame, col: str) -> str | None:
    """max(col) formatted as a UTC string, or None if df is empty."""
    row = df.agg(F.date_format(F.max(col), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("m")).first()
    return row["m"] if row else None
