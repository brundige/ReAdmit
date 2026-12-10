"""Pure cleaning functions for the CMS reference files.

Bronze stores every CMS column as text. Silver picks the columns we need,
gives them proper types and turns CMS placeholders into NULLs:

  'Not Available', 'N/A'  -> NULL
  'Too Few to Report'     -> NULL plus a flag column saying *why* it's NULL

Spark 4 runs in ANSI mode: CAST('N/A' AS INT) raises an error instead of
returning NULL. try_cast / try_to_timestamp return NULL for bad values.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lakehouse.transform.cleaning import normalize_ccn, normalize_zip


def first_present(df: DataFrame, *names: str) -> Column:
    """The first of these columns that exists - survives CMS renaming a header
    (e.g. 'City' became 'City/Town'). NULL if none exist."""
    for name in names:
        if name in df.columns:
            return F.col(name)
    return F.lit(None).cast("string")


def text(col: Column) -> Column:
    v = F.trim(col)
    return F.when((v == "") | v.isin("Not Available", "N/A", "Not Applicable"), None).otherwise(v)


def number(col: Column, type_: str) -> Column:
    return text(col).try_cast(type_)


def us_date(col: Column) -> Column:
    return F.try_to_timestamp(text(col), F.lit("MM/dd/yyyy")).cast("date")


def clean_hospitals(df: DataFrame) -> DataFrame:
    """bronze.cms_hospitals (one snapshot) -> one typed row per hospital."""
    rating = text(first_present(df, "hospital_overall_rating"))
    return df.select(
        normalize_ccn(F.col("facility_id")).alias("facility_id"),
        text(F.col("facility_name")).alias("facility_name"),
        text(first_present(df, "address")).alias("address"),
        text(first_present(df, "city_town", "city")).alias("city"),
        text(F.col("state")).alias("state"),
        normalize_zip(first_present(df, "zip_code")).alias("zip_code"),
        text(first_present(df, "county_parish", "county_name")).alias("county"),
        text(first_present(df, "hospital_type")).alias("hospital_type"),
        text(first_present(df, "hospital_ownership")).alias("hospital_ownership"),
        (text(first_present(df, "emergency_services")) == "Yes").alias("emergency_services"),
        F.when(rating.rlike("^[1-5]$"), rating.try_cast("int")).alias("overall_rating"),
        number(first_present(df, "count_of_readm_measures_better"), "int").alias("readm_measures_better"),
        number(first_present(df, "count_of_readm_measures_no_different"), "int")
        .alias("readm_measures_no_different"),
        number(first_present(df, "count_of_readm_measures_worse"), "int").alias("readm_measures_worse"),
        F.col("_source_version").alias("cms_version"),
    )


def clean_hrrp(df: DataFrame) -> DataFrame:
    """bronze.cms_hrrp (one snapshot) -> one typed row per hospital x condition."""
    readmissions = text(F.col("number_of_readmissions"))
    return df.select(
        normalize_ccn(F.col("facility_id")).alias("facility_id"),
        text(F.col("facility_name")).alias("facility_name"),
        text(F.col("state")).alias("state"),
        text(F.col("measure_name")).alias("measure_name"),
        F.regexp_replace(F.regexp_extract("measure_name", r"READM-30-(.+)-HRRP", 1), "-", "_")
        .alias("condition"),
        number(F.col("number_of_discharges"), "int").alias("cms_discharges"),
        text(F.col("footnote")).alias("footnote"),
        number(F.col("excess_readmission_ratio"), "double").alias("excess_readmission_ratio"),
        number(F.col("predicted_readmission_rate"), "double").alias("predicted_rate"),
        number(F.col("expected_readmission_rate"), "double").alias("expected_rate"),
        number(readmissions, "int").alias("cms_readmissions"),
        (F.coalesce(readmissions, F.lit("")) == "Too Few to Report").alias("readmissions_too_few"),
        us_date(F.col("start_date")).alias("period_start"),
        us_date(F.col("end_date")).alias("period_end"),
        F.col("_source_version").alias("cms_version"),
    )


CMS_CLEANERS = {
    "hospitals": (clean_hospitals, ["facility_id"]),
    "hrrp": (clean_hrrp, ["facility_id", "measure_name"]),
}