from pyspark.sql import SparkSession

from lakehouse.ops import tables
from lakehouse.quality import checks as c
from lakehouse.transform.cleaning import HRRP_CONDITIONS, VALID_STATUSES


def _checks_for(spark: SparkSession, entity: str) -> list[c.Check]:
    if entity == "patients":
        return [
            c.not_null("patient_id"), c.unique("patient_id"),
            c.accepted_values("sex", ["F", "M", "U"]),
            c.unique("mrn", severity="warn"),
            c.expression("mostly_valid_birth_dates", "birth_date_valid", severity="warn"),
        ]
    if entity == "encounters":
        checks = [
            c.not_null("encounter_id"), c.unique("encounter_id"),
            c.accepted_values("status", VALID_STATUSES),
            c.accepted_values("condition", HRRP_CONDITIONS + ["OTHER"]),
            c.expression("discharge_after_admit", "discharge_ts IS NULL OR discharge_ts >= admit_ts"),
            c.expression("plausible_length_of_stay",
                         "discharge_ts IS NULL OR discharge_ts < admit_ts + INTERVAL 365 DAYS",
                         severity="warn"),
        ]
        if tables.table_exists(spark, "silver.patients"):
            checks.append(c.relationship("patient_id", spark.table("silver.patients"), "patient_id"))
        if tables.table_exists(spark, "silver.hospitals"):
            checks.append(c.relationship("facility_id", spark.table("silver.hospitals"), "facility_id"))
        return checks
    if entity == "hospitals":
        return [
            c.not_null("facility_id"), c.unique("facility_id"), c.min_rows(1000),
            c.expression("rating_1_to_5", "overall_rating IS NULL OR overall_rating BETWEEN 1 AND 5"),
            c.expression("state_is_2_letters", "length(state) = 2"),
        ]
    if entity == "hrrp":
        return [
            c.unique("facility_id", "measure_name"),
            c.accepted_values("condition", HRRP_CONDITIONS),
            c.expression("rates_are_percentages",
                         "predicted_rate IS NULL OR predicted_rate BETWEEN 0 AND 100"),
            c.expression("err_plausible",
                         "excess_readmission_ratio IS NULL OR excess_readmission_ratio BETWEEN 0.3 AND 3",
                         severity="warn"),
        ]
    raise ValueError(f"unknown entity {entity}")


def check_silver(spark: SparkSession, entity: str) -> None:
    table = f"silver.{entity}"
    c.run_checks(spark, table, spark.table(table), _checks_for(spark, entity))
