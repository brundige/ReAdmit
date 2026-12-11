"""Gold models: pure functions that build dimensions, the encounter fact and the mart.

The business question: "What is each hospital's 30-day readmission rate for
the six HRRP conditions, and how does it compare with CMS's numbers?"

HRRP-style definitions used here (simplified from the CMS methodology):
  * index stay      - a discharge for one of the six conditions, alive, not
                      transferred out, not against medical advice, not to hospice
  * readmission     - the patient's NEXT admission to ANY hospital, for ANY
                      reason, within 30 days of the index discharge
  * observable      - only count index stays whose 30-day window has closed;
                      a discharge from last week can't be judged yet
"""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse.transform.cleaning import HRRP_CONDITIONS

READMIT_WINDOW_DAYS = 30
NOT_INDEX_DISPOSITIONS = ["expired", "transfer", "ama", "hospice"]

CONDITION_NAMES = {
    "AMI": "Acute myocardial infarction", "HF": "Heart failure", "PN": "Pneumonia",
    "COPD": "Chronic obstructive pulmonary disease", "CABG": "Coronary artery bypass graft",
    "HIP_KNEE": "Elective hip/knee replacement", "OTHER": "Other (not an HRRP condition)",
}


# ------------------------------------------------------------- dimensions --
def dim_hospital(hospitals: DataFrame) -> DataFrame:
    return hospitals.select(
        "facility_id", "facility_name", "city", "state", "zip_code", "county",
        "hospital_type", "hospital_ownership", "emergency_services", "overall_rating", "cms_version",
    )


def dim_patient(patients: DataFrame) -> DataFrame:
    """De-identified: no names, no MRN, no full birth date, 3-digit zip only.

    Gold is what analysts and dashboards see, so it keeps only what they need
    (data minimisation). Identifiers stay in silver, behind tighter access.
    """
    return patients.select(
        "patient_id",
        "sex",
        F.year("birth_date").alias("birth_year"),
        F.substring("zip_code", 1, 3).alias("zip3"),
    )


def dim_condition(spark: SparkSession) -> DataFrame:
    rows = [(code, name, code in HRRP_CONDITIONS,
             f"READM-30-{code.replace('_', '-')}-HRRP" if code in HRRP_CONDITIONS else None)
            for code, name in CONDITION_NAMES.items()]
    return spark.createDataFrame(rows, "condition string, condition_name string, "
                                       "is_hrrp boolean, hrrp_measure string")


def dim_date(spark: SparkSession, start: str, end: str) -> DataFrame:
    """One row per calendar day between start and end (inclusive), 'YYYY-MM-DD'."""
    days = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS date")
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


# ------------------------------------------------------------------- fact --
def fct_encounters(encounters: DataFrame, patients: DataFrame) -> DataFrame:
    """Grain: one row per encounter (hospital stay), with readmission outcome.

    Pass ALL encounters of the patients you want to (re)compute: the
    readmission flag of a stay depends on that patient's *next* stay.
    """
    by_patient = Window.partitionBy("patient_id").orderBy("admit_ts", "encounter_id")
    active = (
        encounters.where(F.col("status") != "cancelled")
        .withColumn("next_encounter_id", F.lead("encounter_id").over(by_patient))
        .withColumn("next_admit_ts", F.lead("admit_ts").over(by_patient))
    )
    # Cancelled stays stay in the fact (so a cancellation updates the row) but
    # never count as anyone's "next admission".
    cancelled = (
        encounters.where(F.col("status") == "cancelled")
        .withColumn("next_encounter_id", F.lit(None).cast("bigint"))
        .withColumn("next_admit_ts", F.lit(None).cast("timestamp"))
    )
    with_next = active.unionByName(cancelled)
    days_to_next = F.datediff(F.to_date("next_admit_ts"), F.to_date("discharge_ts"))
    readmitted = (
        F.col("discharge_ts").isNotNull()
        & (F.col("next_admit_ts") > F.col("discharge_ts"))
        & (days_to_next <= READMIT_WINDOW_DAYS)
    )
    index_eligible = (
        (F.col("status") == "discharged")
        & F.col("condition").isin(HRRP_CONDITIONS)
        & ~F.coalesce(F.col("discharge_disposition"), F.lit("")).isin(NOT_INDEX_DISPOSITIONS)
    )
    return (
        with_next.join(patients.select("patient_id", "birth_date"), "patient_id", "left")
        .select(
            "encounter_id",
            "patient_id",
            "facility_id",
            "condition",
            "primary_dx",
            "status",
            "discharge_disposition",
            "admit_ts",
            "discharge_ts",
            F.date_format("admit_ts", "yyyyMMdd").cast("int").alias("admit_date_key"),
            F.date_format("discharge_ts", "yyyyMMdd").cast("int").alias("discharge_date_key"),
            F.datediff(F.to_date("discharge_ts"), F.to_date("admit_ts")).alias("length_of_stay_days"),
            F.floor(F.months_between(F.to_date("admit_ts"), "birth_date") / 12).cast("int")
            .alias("age_at_admit"),
            index_eligible.alias("is_index_stay"),
            F.coalesce(readmitted, F.lit(False)).alias("readmitted_30d"),
            F.when(readmitted, days_to_next).alias("days_to_readmission"),
            F.when(readmitted, F.col("next_encounter_id")).alias("readmission_encounter_id"),
            "updated_at",
        )
    )


# ------------------------------------------------------------------- mart --
def mart_readmissions(fct: DataFrame, hospitals: DataFrame, hrrp: DataFrame, as_of: str) -> DataFrame:
    """One row per hospital x condition x discharge month, next to CMS's figures.

    as_of: 'YYYY-MM-DD', the latest clinical date in the data. Index stays
    discharged in the last 30 days before it are left out: their outcome is
    not known yet, and counting them would make rates look too good.
    """
    observable = (
        fct.where("is_index_stay")
        .where(F.to_date("discharge_ts") <= F.date_sub(F.lit(as_of).cast("date"), READMIT_WINDOW_DAYS))
    )
    ours = (
        observable
        .withColumn("discharge_month", F.trunc("discharge_ts", "month"))
        .groupBy("facility_id", "condition", "discharge_month")
        .agg(
            F.count("*").alias("index_stays"),
            F.sum(F.col("readmitted_30d").cast("int")).alias("readmissions_30d"),
            F.avg("length_of_stay_days").alias("avg_length_of_stay"),
        )
        .withColumn("observed_rate", F.round(100 * F.col("readmissions_30d") / F.col("index_stays"), 2))
    )
    cms = hrrp.select(
        "facility_id", "condition",
        F.col("predicted_rate").alias("cms_predicted_rate"),
        F.col("expected_rate").alias("cms_expected_rate"),
        F.col("excess_readmission_ratio").alias("cms_excess_readmission_ratio"),
        "cms_discharges", "cms_readmissions", "period_start", "period_end",
    )
    hosp = hospitals.select("facility_id", "facility_name", "state", "hospital_ownership", "overall_rating")
    return (
        ours.join(hosp, "facility_id", "left")
        .join(cms, ["facility_id", "condition"], "left")
        .withColumn("as_of_date", F.lit(as_of).cast("date"))
    )