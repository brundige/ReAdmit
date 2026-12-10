import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """A plain local Spark session: no Iceberg, no S3 - fast unit tests."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()