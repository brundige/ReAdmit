"""Creates teh lakehouse namespaces Bronze,Silver, Gold etc"""

# Run: python -m lakehouse.jobs.bootstrap

from lakehouse.config import NAMESPACES
from lakehouse.spark import get_spark


def main() -> None:
    spark = get_spark("bootstrap")
    for ns in NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
        print(f" namespace ready{ns}")
    spark.sql("SHOW NAMESPACES").show()
    spark.stop()


if __name__ == "__main__":
    main()
