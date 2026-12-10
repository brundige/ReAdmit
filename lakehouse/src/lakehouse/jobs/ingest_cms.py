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