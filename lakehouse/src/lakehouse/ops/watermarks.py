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