"""Daily Iceberg table maintenance.

Every commit (append, MERGE, replace) creates a new snapshot and new files.
Frequent small batches mean lots of small files and old snapshots piling
up. This job:

  rewrite_data_files  - compacts small files into bigger ones
  rewrite_manifests   - compacts the metadata that lists those files
  expire_snapshots    - deletes snapshots older than N days (ends time travel there)
  remove_orphan_files - deletes files no snapshot references (e.g. from failed writes)

Run:  python -m lakehouse.jobs.maintenance
"""
from lakehouse.config import CATALOG
from lakehouse.spark import get_spark

KEEP_SNAPSHOT_DAYS = 7
ORPHAN_MIN_AGE_DAYS = 3  # never delete files younger than any in-flight write


def list_tables(spark, namespaces=("bronze", "silver", "gold", "quarantine", "ops")):
    found = []
    for ns in namespaces:
        for row in spark.sql(f"SHOW TABLES IN {ns}").collect():
            found.append(f"{ns}.{row['tableName']}")
    return found


def ts_days_ago(spark, days: int) -> str:
    return spark.sql(
        f"SELECT date_format(current_timestamp() - INTERVAL {days} DAYS, "
        f"'yyyy-MM-dd HH:mm:ss') AS ts"
    ).first()["ts"]


def main() -> None:
    spark = get_spark("maintenance")
    expire_before = ts_days_ago(spark, KEEP_SNAPSHOT_DAYS)
    orphan_before = ts_days_ago(spark, ORPHAN_MIN_AGE_DAYS)

    for table in list_tables(spark):
        print(f"[maintenance] {table}")
        spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{table}')").show(truncate=False)
        spark.sql(f"CALL {CATALOG}.system.rewrite_manifests(table => '{table}')").show(truncate=False)
        spark.sql(
            f"CALL {CATALOG}.system.expire_snapshots(table => '{table}', "
            f"older_than => TIMESTAMP '{expire_before}', retain_last => 10)"
        ).show(truncate=False)
        spark.sql(
            f"CALL {CATALOG}.system.remove_orphan_files(table => '{table}', "
            f"older_than => TIMESTAMP '{orphan_before}')"
        ).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()