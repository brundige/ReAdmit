"""Pure cleaning functions for the EHR data: DataFrame in -> DataFrame(s) out.

Nothing here reads or writes tables, which makes every rule easy to unit
test with a tiny in-memory DataFrame (see tests/test_cleaning.py).
"""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

VALID_STATUSES = ["admitted", "discharged", "cancelled"]
HRRP_CONDITIONS = ["AMI", "HF", "PN", "COPD", "CABG", "HIP_KNEE"]

# What clinicians type -> HRRP condition code
CONDITION_ALIASES = {
    "acute myocardial infarction": "AMI", "ami": "AMI", "heart attack": "AMI", "acute mi": "AMI",
    "heart failure": "HF", "hf": "HF", "chf": "HF", "congestive heart failure": "HF",
    "pneumonia": "PN", "pna": "PN", "community acquired pneumonia": "PN",
    "copd": "COPD", "copd exacerbation": "COPD", "chronic obstructive pulmonary disease": "COPD",
    "cabg": "CABG", "coronary artery bypass graft": "CABG", "bypass surgery": "CABG",
    "total knee replacement": "HIP_KNEE", "total hip replacement": "HIP_KNEE",
    "tha/tka": "HIP_KNEE", "hip/knee arthroplasty": "HIP_KNEE",
}
# Fallback when the free text is empty or unknown: ICD-10 code prefix -> condition
DX_PREFIXES = [("I21", "AMI"), ("I22", "AMI"), ("I50", "HF"), ("I11.0", "HF"),
               ("J18", "PN"), ("J15", "PN"), ("J44", "COPD")]

BRONZE_META = ["_batch_id", "_source"]


# --------------------------------------------------------------------------
# Generic helpers
# --------------------------------------------------------------------------
def latest_per_key(df: DataFrame, keys: list[str], order_col: str = "updated_at") -> DataFrame:
    """Keep only the newest version of each key.

    Bronze is append-only, so one encounter can appear many times (admitted,
    then discharged...). Ties on updated_at are broken by the latest ingestion.
    """
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc(), F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def split_valid(df: DataFrame, rules: dict[str, Column]) -> tuple[DataFrame, DataFrame]:
    """Split rows into (valid, rejected).

    rules maps a reason name to a condition that must be TRUE for a valid
    row. A NULL condition counts as a failure. Rejected rows get a
    `_dq_reason` column listing every rule they broke, e.g.
    "missing_patient_id;discharge_before_admit".
    """
    failures = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()]
    tagged = df.withColumn("_dq_reasons", F.array_compact(F.array(*failures)))
    valid = tagged.where(F.size("_dq_reasons") == 0).drop("_dq_reasons")
    rejected = (
        tagged.where(F.size("_dq_reasons") > 0)
        .withColumn("_dq_reason", F.array_join("_dq_reasons", ";"))
        .drop("_dq_reasons")
    )
    return valid, rejected


def map_values(col: Column, mapping: dict) -> Column:
    """Look a column up in a Python dict, as one Spark expression (no UDF)."""
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])[col]


def normalize_ccn(col: Column) -> Column:
    """CMS Certification Numbers are 6 characters; '10001' lost its leading zero."""
    v = F.upper(F.trim(col))
    return F.when(v.rlike(r"^[0-9]{4,5}$"), F.lpad(v, 6, "0")).otherwise(v)


def normalize_zip(col: Column) -> Column:
    digits = F.regexp_replace(col, r"[^0-9]", "")
    return (F.when(F.length(digits) == 5, digits)
             .when(F.length(digits).between(3, 4), F.lpad(digits, 5, "0")))


def condition_code(text: Column, dx: Column) -> Column:
    by_text = map_values(F.lower(F.trim(text)), CONDITION_ALIASES)
    by_dx = F.coalesce(*[F.when(F.upper(F.trim(dx)).startswith(p), F.lit(c)) for p, c in DX_PREFIXES])
    return F.coalesce(by_text, by_dx, F.lit("OTHER"))


# --------------------------------------------------------------------------
# Per-entity cleaning
# --------------------------------------------------------------------------
def clean_patients(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    # Two kinds of fixes:
    #  * REPAIR - the row is still useful: fix it and flag it
    #             (impossible birth date -> NULL, unknown sex -> 'U', 4-digit zip -> padded)
    #  * REJECT - the row is unusable: send it to quarantine (no patient_id)
    sex = F.lower(F.trim("sex"))
    birth_ok = F.col("birth_date").between(F.lit("1900-01-01").cast("date"), F.current_date())
    cleaned = (
        df.drop(*BRONZE_META)
        .withColumn("mrn", F.upper(F.trim("mrn")))
        .withColumn("first_name", F.initcap(F.trim("first_name")))
        .withColumn("last_name", F.initcap(F.trim("last_name")))
        .withColumn("sex", F.when(sex.isin("f", "female"), "F").when(sex.isin("m", "male"), "M")
                    .otherwise("U"))
        .withColumn("birth_date_valid", F.coalesce(birth_ok, F.lit(False)))
        .withColumn("birth_date", F.when(birth_ok, F.col("birth_date")))
        .withColumn("zip_code", normalize_zip(F.col("zip_code")))
    )
    return split_valid(cleaned, {
        "missing_patient_id": F.col("patient_id").isNotNull(),
    })


def clean_encounters(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    cleaned = (
        df.drop(*BRONZE_META)
        .withColumn("facility_id", normalize_ccn(F.col("facility_id")))
        .withColumn("condition_raw", F.col("condition"))
        .withColumn("condition", condition_code(F.col("condition"), F.col("primary_dx")))
        .withColumn("primary_dx", F.upper(F.trim("primary_dx")))
        .withColumn("status", F.lower(F.trim("status")))
        .withColumn("discharge_disposition", F.lower(F.trim("discharge_disposition")))
    )
    discharged = F.col("status") == "discharged"
    return split_valid(cleaned, {
        "missing_encounter_id": F.col("encounter_id").isNotNull(),
        "missing_patient_id": F.col("patient_id").isNotNull(),
        "missing_facility_id": F.col("facility_id").isNotNull() & (F.col("facility_id") != ""),
        "missing_admit_ts": F.col("admit_ts").isNotNull(),
        "invalid_status": F.col("status").isin(VALID_STATUSES),
        "discharged_without_date": ~discharged | F.col("discharge_ts").isNotNull(),
        "discharge_before_admit": F.col("discharge_ts").isNull()
                                  | (F.col("discharge_ts") >= F.col("admit_ts")),
    })


CLEANERS = {
    "patients": clean_patients,
    "encounters": clean_encounters,
}