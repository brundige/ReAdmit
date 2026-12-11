"""Gold: build the star schema and the readmissions mart from silver.

  dim_hospital, dim_patient, dim_condition, dim_date -> fully rebuilt each run
  fct_encounters    -> incremental: recompute every stay of patients whose
                       encounters changed, then MERGE
  mart_readmissions -> rebuilt from the fact (small aggregate)

Run:  python -m lakehouse.jobs.build_gold
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning

from lakehouse.model import star
from lakehouse.ops import tables, watermarks
from lakehouse.quality import checks as c
from lakehouse.spark import get_spark

PIPELINE = "gold"


def build_dimensions(spark: SparkSession) -> None:
    tables.replace(star.dim_hospital(spark.table("silver.hospitals")), "gold.dim_hospital")
    tables.replace(star.dim_patient(spark.table("silver.patients")), "gold.dim_patient")
    tables.replace(star.dim_condition(spark), "gold.dim_condition")

    bounds = spark.table("silver.encounters").agg(
        F.date_format(F.min("admit_ts"), "yyyy-MM-dd").alias("lo"),
        F.date_format(F.date_add(F.max("admit_ts"), 365), "yyyy-MM-dd").alias("hi"),
    ).first()
    if bounds["lo"]:
        tables.replace(star.dim_date(spark, bounds["lo"], bounds["hi"]), "gold.dim_date")


def build_fact(spark: SparkSession) -> None:
    """Late-arriving facts: a new admission today can turn last month's stay
    into a readmission. So when any encounter of a patient changes, recompute
    ALL of that patient's stays."""
    low = watermarks.get_watermark(spark, PIPELINE, "fct_encounters")
    encounters = spark.table("silver.encounters")
    changed = encounters.where(F.col("_silver_loaded_at") > F.lit(low).cast("timestamp"))
    high = tables.max_as_string(changed, "_silver_loaded_at")
    if high is None:
        print("[gold] fct_encounters: no changed encounters")
        return

    affected_patients = changed.select("patient_id").distinct()
    fact = star.fct_encounters(
        encounters.join(affected_patients, "patient_id", "left_semi"),
        spark.table("silver.patients"),
    )
    tables.merge_upsert(fact, "gold.fct_encounters", ["encounter_id"],
                        partition_by=[partitioning.months("admit_ts")])
    watermarks.set_watermark(spark, PIPELINE, "fct_encounters", high)
    print(f"[gold] fct_encounters: recomputed {affected_patients.count()} patient(s), up to {high}")


def build_mart(spark: SparkSession) -> None:
    fct = spark.table("gold.fct_encounters")
    as_of = fct.agg(F.date_format(F.max("admit_ts"), "yyyy-MM-dd")).first()[0]
    mart = star.mart_readmissions(fct, spark.table("silver.hospitals"), spark.table("silver.hrrp"), as_of)
    tables.replace(mart, "gold.mart_readmissions")
    print(f"[gold] mart_readmissions: rebuilt as of {as_of}")


def check_gold(spark: SparkSession) -> None:
    fct = spark.table("gold.fct_encounters")
    c.run_checks(spark, "gold.fct_encounters", fct, [
        c.unique("encounter_id"),
        c.not_null("admit_date_key"),
        c.expression("readmission_after_discharge",
                     "NOT readmitted_30d OR days_to_readmission BETWEEN 0 AND 30"),
        c.expression("non_negative_length_of_stay",
                     "length_of_stay_days IS NULL OR length_of_stay_days >= 0"),
        c.relationship("facility_id", spark.table("gold.dim_hospital"), "facility_id"),
        c.relationship("patient_id", spark.table("gold.dim_patient"), "patient_id"),
        c.relationship("admit_date_key", spark.table("gold.dim_date"), "date_key", severity="error"),
    ])
    c.run_checks(spark, "gold.mart_readmissions", spark.table("gold.mart_readmissions"), [
        c.min_rows(1),
        c.unique("facility_id", "condition", "discharge_month"),
        c.expression("rate_is_percentage", "observed_rate BETWEEN 0 AND 100"),
        c.expression("has_cms_benchmark", "cms_predicted_rate IS NOT NULL", severity="warn"),
    ])


def main() -> None:
    spark = get_spark("build_gold")
    watermarks.ensure_table(spark)
    needed = ["silver.encounters", "silver.patients", "silver.hospitals", "silver.hrrp"]
    missing = [t for t in needed if not tables.table_exists(spark, t)]
    if missing:
        print(f"[gold] waiting for silver tables: {missing}")
        return
    build_dimensions(spark)
    build_fact(spark)
    build_mart(spark)
    check_gold(spark)
    spark.stop()


if __name__ == "__main__":
    main()