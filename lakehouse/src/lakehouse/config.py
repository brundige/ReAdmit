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

    # Ingestion: ignore source rows changed in the last N seconds (see ingest_bronze.upper_bound)
    ingest_lag_seconds: int = field(default_factory=lambda: int(_env("INGEST_LAG_SECONDS", "60")))


settings = Settings()
