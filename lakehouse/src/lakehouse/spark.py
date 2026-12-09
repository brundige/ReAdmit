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
        # Make "lakehouse" the default catalog so we can write silver.orders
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
