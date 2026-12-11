"""Silver: deduplicate, clean, validate and publish bronze data.

EHR entities (patients, encounters) are processed incrementally:
  1. read bronze rows ingested since the last silver run (_ingested_at watermark)
  2. keep the latest version per primary key
  3. clean + validate -> valid rows and rejected rows
  4. MERGE valid rows into silver.<entity>, append rejects to quarantine.<entity>
  5. run data-quality checks on the silver table (quality/silver_checks.py)
  6. advance the watermark

CMS reference data (hospitals, hrrp) arrives as full snapshots, so silver
simply holds the newest snapshot: when bronze has a newer version, clean it
and atomically replace silver.<dataset>.

Run:  python -m lakehouse.jobs.build_silver
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import CMS_DATASETS, SOURCE_TABLES
from lakehouse.ops import tables, watermarks
from lakehouse.quality.silver_checks import check_silver
from lakehouse.spark import get_spark
from lakehouse.transform.cleaning import CLEANERS, latest_per_key
from lakehouse.transform.cms_cleaning import CMS_CLEANERS

PIPELINE = "silver"


def build_entity(spark: SparkSession, entity: str, keys: list[str]) -> None:
    bronze_table = f"bronze.{entity}"
    if not tables.table_exists(spark, bronze_table):
        print(f"[silver] {entity}: no bronze table yet, skipping")
        return

    low = watermarks.get_watermark(spark, PIPELINE, entity)
    new_rows = (
        spark.table(bronze_table)
        .where(F.col("_ingested_at") > F.lit(low).cast("timestamp"))
        .cache()
    )
    if new_rows.isEmpty():
        print(f"[silver] {entity}: nothing new since {low}")
        new_rows.unpersist()
        return

    high = tables.max_as_string(new_rows, "_ingested_at")
    latest = latest_per_key(new_rows, keys)
    valid, rejected = CLEANERS[entity](latest)

    valid = valid.withColumn("_silver_loaded_at", F.current_timestamp()).drop("_ingested_at")
    tables.merge_upsert(valid, f"silver.{entity}", keys)

    rejected = rejected.withColumn("_quarantined_at", F.current_timestamp())
    n_rejected = rejected.count()
    if n_rejected:
        tables.append(rejected, f"quarantine.{entity}")

    check_silver(spark, entity)
    watermarks.set_watermark(spark, PIPELINE, entity, high)
    new_rows.unpersist()
    print(f"[silver] {entity}: merged batch up to {high}, quarantined {n_rejected} row(s)")


def build_cms(spark: SparkSession, dataset: str) -> None:
    bronze_table = f"bronze.cms_{dataset}"
    if not tables.table_exists(spark, bronze_table):
        print(f"[silver] {dataset}: no CMS data in bronze yet, skipping")
        return

    latest_version = spark.table(bronze_table).agg(F.max("_source_version")).first()[0]
    current = watermarks.get_watermark(spark, PIPELINE, f"cms_{dataset}")[:10]
    if latest_version <= current and tables.table_exists(spark, f"silver.{dataset}"):
        print(f"[silver] {dataset}: already on CMS version {current}")
        return

    clean, keys = CMS_CLEANERS[dataset]
    snapshot = spark.table(bronze_table).where(F.col("_source_version") == latest_version)
    tables.replace(clean(snapshot).withColumn("_silver_loaded_at", F.current_timestamp()),
                   f"silver.{dataset}")
    check_silver(spark, dataset)
    watermarks.set_watermark(spark, PIPELINE, f"cms_{dataset}", f"{latest_version} 00:00:00.000000")
    print(f"[silver] {dataset}: published CMS version {latest_version}")


def main() -> None:
    spark = get_spark("build_silver")
    watermarks.ensure_table(spark)
    for dataset in CMS_DATASETS:          # reference data first: EHR checks look hospitals up
        build_cms(spark, dataset)
    for entity, keys in SOURCE_TABLES.items():
        build_entity(spark, entity, keys)
    spark.stop()


if __name__ == "__main__":
    main()