# 06 · Silver: deduplicate, clean, validate

> **Goal:** turn raw bronze into clean, typed, current tables (one row per patient,
> encounter, hospital and HRRP measure), set bad rows aside with a reason, and
> unit-test every rule.

## Concepts

### What silver means

Silver tables answer *"what is the current, correct state of each entity?"*:

- **Deduplicated:** one row per primary key, the latest version.
- **Standardised:** `"  CHF "` → `HF`, `"Female"` → `F`, `10001` → `010001`.
- **Typed:** `"N/A"` → `NULL`, `"07/01/2021"` → a real `DATE`, rates as `DOUBLE`.
- **Validated:** rows that break a rule don't enter silver.

### Repair vs reject

Not every problem means "throw the row away":

| Problem | Decision | Why |
|---|---|---|
| Birth date in 2099 | **Repair**: `birth_date = NULL`, `birth_date_valid = false` | The patient is real; their stays matter |
| Zip `2134` | **Repair**: pad to `02134` | Lost leading zero, obvious fix |
| Sex `"X"` / empty | **Repair**: `U` (unknown) | Keep the stay |
| Facility ID `10001` | **Repair**: pad to `010001` | CCNs are 6 characters |
| Condition text empty | **Repair**: derive from the ICD-10 code (`I50.9` → `HF`) | A second source of truth exists |
| Encounter without `patient_id` | **Reject** → quarantine | Can't link stays: readmissions impossible |
| Discharged *before* admitted | **Reject** → quarantine | Length of stay and readmission windows would be nonsense |

Rejected rows go to `quarantine.<entity>` with a `_dq_reason` like
`"missing_patient_id;discharge_before_admit"`. Nothing disappears silently.

### Two refresh styles

- **EHR (incremental):** read bronze rows since the silver watermark, keep the latest
  version per key, clean, then **MERGE**: insert new keys, update existing keys only
  if the incoming row is at least as new. Replays and duplicate bronze rows become
  harmless.
- **CMS (snapshot):** when bronze has a newer version, clean that snapshot and
  **atomically replace** the silver table. Dashboards see the old version or the new
  one, never a mix.

### Pure functions = testable

Cleaning logic is plain DataFrame → DataFrame functions. No tables, no S3. Unit
tests build tiny DataFrames (or read small fixture CSVs) and run in seconds.

## Steps

### 1. EHR cleaning rules

**`src/lakehouse/transform/cleaning.py`**

```python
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
```

Highlights:

- **`latest_per_key`** uses a window function: number each key's versions newest
  first, keep row 1.
- **`split_valid`** evaluates every rule, collects the names of the failed ones, and
  splits on whether that list is empty. `coalesce(cond, False)` makes a `NULL` result
  (e.g. `NULL >= admit_ts`) count as a failure. SQL's three-valued logic would
  otherwise let it slip through.
- **`condition_code`** tries the free text first, then the ICD-10 prefix, then falls
  back to `OTHER`: a precedence chain built from `coalesce`. Real HRRP cohorts are
  defined by diagnosis and procedure codes; we approximate.
- **`map_values`** turns a Python dict into a Spark map literal: one expression, no
  Python UDF. UDFs ship every row to a Python process and are much slower.

### 2. CMS cleaning rules

**`src/lakehouse/transform/cms_cleaning.py`**

```python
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
```

Highlights:

- **`try_cast` / `try_to_timestamp`.** Spark 4 runs in **ANSI mode** by default:
  `CAST('N/A' AS INT)` *throws* instead of returning NULL. With messy public data
  you want NULL for bad values, which the `try_` functions give you.
- **`readmissions_too_few`** keeps the *reason* a value is missing. "Not reported for
  privacy" and "zero readmissions" mean very different things; never let both become
  an indistinguishable NULL.
- **`first_present`** tolerates header renames between CMS releases (`City` became
  `City/Town` at some point). Silver's *output* columns stay stable (`city`) even when
  the input changes. That's silver's job.

### 3. Unit tests

**`tests/conftest.py`**

```python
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
```

**`tests/test_cleaning.py`**

```python
from datetime import date, datetime

from lakehouse.transform import cleaning

T1 = datetime(2026, 1, 1, 10, 0, 0)
T2 = datetime(2026, 1, 1, 11, 0, 0)
META = "created_at timestamp, updated_at timestamp, _ingested_at timestamp, _batch_id string, _source string"


def test_latest_per_key_keeps_newest_version(spark):
    df = spark.createDataFrame(
        [(1, "admitted", T1, T1), (1, "discharged", T2, T2), (2, "admitted", T1, T1)],
        "encounter_id long, status string, updated_at timestamp, _ingested_at timestamp",
    )
    result = {r.encounter_id: r.status for r in cleaning.latest_per_key(df, ["encounter_id"]).collect()}
    assert result == {1: "discharged", 2: "admitted"}


def test_clean_patients_repairs_and_rejects(spark):
    df = spark.createDataFrame(
        [
            (1, "  mrn123 ", "ana", "kim", date(1950, 5, 1), "Female", "2134", T1, T1, T1, "b", "s"),
            (2, "MRN456", "BEN", "LEE", date(2099, 5, 1), " male", "90210", T1, T1, T1, "b", "s"),
            (3, "MRN789", "chen", "wu", date(1960, 1, 1), "X", "12", T1, T1, T1, "b", "s"),
            (None, "MRN000", "dara", "ali", date(1970, 1, 1), "F", "10001", T1, T1, T1, "b", "s"),
        ],
        f"patient_id long, mrn string, first_name string, last_name string, birth_date date, "
        f"sex string, zip_code string, {META}",
    )
    valid, rejected = cleaning.clean_patients(df)
    rows = {r.patient_id: r for r in valid.collect()}

    assert rows[1].mrn == "MRN123" and rows[1].first_name == "Ana"
    assert rows[1].sex == "F" and rows[1].zip_code == "02134"        # leading zero restored
    assert rows[2].sex == "M" and rows[2].birth_date is None and not rows[2].birth_date_valid
    assert rows[3].sex == "U" and rows[3].zip_code is None
    assert [r._dq_reason for r in rejected.collect()] == ["missing_patient_id"]


def test_clean_encounters(spark):
    def enc(eid, pid, fid, cond, dx, status, admit, discharge):
        return (eid, pid, fid, cond, dx, status, admit, discharge, "home", T1, T1, T1, "b", "s")

    df = spark.createDataFrame(
        [
            enc(1, 10, "10001", "  CHF ", "i50.9", " Discharged", T1, T2),   # fixes: ccn, condition, status
            enc(2, 10, "010001", "", "J18.9", "admitted", T1, None),         # condition from ICD-10 code
            enc(3, 11, "010005", "Sepsis", "A41.9", "admitted", T1, None),   # not an HRRP condition
            enc(4, None, None, "HF", "I50.9", "lost", T2, T1),               # everything wrong
        ],
        f"encounter_id long, patient_id long, facility_id string, condition string, primary_dx string, "
        f"status string, admit_ts timestamp, discharge_ts timestamp, discharge_disposition string, {META}",
    )
    valid, rejected = cleaning.clean_encounters(df)
    rows = {r.encounter_id: r for r in valid.collect()}

    assert rows[1].facility_id == "010001" and rows[1].condition == "HF" and rows[1].status == "discharged"
    assert rows[1].condition_raw == "  CHF " and rows[1].primary_dx == "I50.9"
    assert rows[2].condition == "PN"
    assert rows[3].condition == "OTHER"
    assert rejected.first()._dq_reason == (
        "missing_patient_id;missing_facility_id;invalid_status;discharge_before_admit")
```

**`tests/test_cms_cleaning.py`**

```python
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from lakehouse.jobs.ingest_cms import normalize_columns, read_snapshot
from lakehouse.transform.cms_cleaning import clean_hospitals, clean_hrrp

FIXTURES = Path(__file__).parent / "fixtures"


def _bronze(spark, name):
    """What ingest_cms puts in bronze: all strings, normalised names, a version."""
    df = normalize_columns(read_snapshot(spark, str(FIXTURES / name)))
    return df.withColumn("_source_version", F.lit("2026-10-26"))


def test_bronze_keeps_everything_as_text(spark):
    df = _bronze(spark, "hospitals_sample.csv")
    assert "city_town" in df.columns and "county_parish" in df.columns
    assert dict(df.dtypes)["facility_id"] == "string"
    assert df.where("facility_id = '010001'").count() == 1   # leading zero survived


def test_clean_hospitals(spark):
    rows = {r.facility_id: r for r in clean_hospitals(_bronze(spark, "hospitals_sample.csv")).collect()}
    assert rows["010001"].overall_rating == 4 and rows["010001"].city == "DOTHAN"
    assert rows["010001"].emergency_services is True
    assert rows["011300"].overall_rating is None          # 'Not Available'
    assert rows["024567"].emergency_services is False
    assert rows["024567"].address == "2 OAK AVE, SUITE 100"   # quoted comma parsed correctly
    assert rows["010001"].readm_measures_better == 2


def test_clean_hrrp(spark):
    df = clean_hrrp(_bronze(spark, "hrrp_sample.csv"))
    rows = {(r.facility_id, r.condition): r for r in df.collect()}

    hip = rows[("010001", "HIP_KNEE")]
    assert hip.cms_discharges is None                     # 'N/A'
    assert hip.cms_readmissions is None and hip.readmissions_too_few
    assert hip.predicted_rate == 4.5734

    hf = rows[("010001", "HF")]
    assert hf.cms_readmissions == 136 and not hf.readmissions_too_few
    assert hf.excess_readmission_ratio == 1.0233
    assert hf.period_start == date(2021, 7, 1) and hf.period_end == date(2024, 6, 30)

    assert rows[("010005", "CABG")].predicted_rate is None
    assert {c for (_, c) in rows} == {"AMI", "HF", "PN", "COPD", "CABG", "HIP_KNEE"}
```

The CMS tests read the fixture CSVs from chapter 04 with the *same* reader
`ingest_cms` uses, so they also prove that leading zeros, quoted commas and
`Not Available` survive bronze.

Run them: right-click `tests` → **Run 'pytest in tests'**, or:

```bash
$ pytest -q tests/test_cleaning.py tests/test_cms_cleaning.py
```

### 4. A temporary quality-check stub

The silver job calls `check_silver(...)`, which you'll write properly in chapter 07.
For now create a stub so the job runs:

```python
# src/lakehouse/quality/silver_checks.py   (temporary, replaced in chapter 07)
def check_silver(spark, entity):
    pass
```

### 5. The silver job

**`src/lakehouse/jobs/build_silver.py`**

```python
"""Silver: deduplicate, clean, validate and publish bronze data.

EHR entities (patients, encounters) are processed incrementally:
  1. read bronze rows ingested since the last silver run (_ingested_at watermark)
  2. keep the latest version per primary key
  3. clean + validate -> valid rows and rejected rows
  4. MERGE valid rows into silver.<entity>, append rejects to quarantine.<entity>
  5. run data-quality checks on the silver table (chapter 07)
  6. advance the watermark

CMS reference data (hospitals, hrrp) arrives as full snapshots, so silver
simply holds the newest snapshot: when bronze has a newer version, clean it
and atomically replace silver.<dataset>.

Run:  python -m lakehouse.jobs.build_silver
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import CMS_DATASETS, SOURCE_TABLES
from lakehouse.ops import tables, watermarks
from lakehouse.quality.silver_checks import check_silver
from lakehouse.spark import get_spark
from lakehouse.transform.cleaning import CLEANERS, latest_per_key
from lakehouse.transform.cms_cleaning import CMS_CLEANERS

PIPELINE = "silver"


def build_entity(spark: SparkSession, entity: str, keys: list[str]) -> None:
    bronze_table = f"bronze.{entity}"
    if not tables.table_exists(spark, bronze_table):
        print(f"[silver] {entity}: no bronze table yet, skipping")
        return

    low = watermarks.get_watermark(spark, PIPELINE, entity)
    new_rows = (
        spark.table(bronze_table)
        .where(F.col("_ingested_at") > F.lit(low).cast("timestamp"))
        .cache()
    )
    if new_rows.isEmpty():
        print(f"[silver] {entity}: nothing new since {low}")
        new_rows.unpersist()
        return

    high = tables.max_as_string(new_rows, "_ingested_at")
    latest = latest_per_key(new_rows, keys)
    valid, rejected = CLEANERS[entity](latest)

    valid = valid.withColumn("_silver_loaded_at", F.current_timestamp()).drop("_ingested_at")
    tables.merge_upsert(valid, f"silver.{entity}", keys)

    rejected = rejected.withColumn("_quarantined_at", F.current_timestamp())
    n_rejected = rejected.count()
    if n_rejected:
        tables.append(rejected, f"quarantine.{entity}")

    check_silver(spark, entity)
    watermarks.set_watermark(spark, PIPELINE, entity, high)
    new_rows.unpersist()
    print(f"[silver] {entity}: merged batch up to {high}, quarantined {n_rejected} row(s)")


def build_cms(spark: SparkSession, dataset: str) -> None:
    bronze_table = f"bronze.cms_{dataset}"
    if not tables.table_exists(spark, bronze_table):
        print(f"[silver] {dataset}: no CMS data in bronze yet, skipping")
        return

    latest_version = spark.table(bronze_table).agg(F.max("_source_version")).first()[0]
    current = watermarks.get_watermark(spark, PIPELINE, f"cms_{dataset}")[:10]
    if latest_version <= current and tables.table_exists(spark, f"silver.{dataset}"):
        print(f"[silver] {dataset}: already on CMS version {current}")
        return

    clean, keys = CMS_CLEANERS[dataset]
    snapshot = spark.table(bronze_table).where(F.col("_source_version") == latest_version)
    tables.replace(clean(snapshot).withColumn("_silver_loaded_at", F.current_timestamp()),
                   f"silver.{dataset}")
    check_silver(spark, dataset)
    watermarks.set_watermark(spark, PIPELINE, f"cms_{dataset}", f"{latest_version} 00:00:00.000000")
    print(f"[silver] {dataset}: published CMS version {latest_version}")


def main() -> None:
    spark = get_spark("build_silver")
    watermarks.ensure_table(spark)
    for dataset in CMS_DATASETS:          # reference data first: EHR checks look hospitals up
        build_cms(spark, dataset)
    for entity, keys in SOURCE_TABLES.items():
        build_entity(spark, entity, keys)
    spark.stop()


if __name__ == "__main__":
    main()
```

Order matters: write → checks → **then** watermark. If anything fails, the watermark
doesn't move and the next run reprocesses the same data, which the version-guarded
MERGE (and the atomic replace) makes safe. CMS runs first because the EHR checks in
chapter 07 look encounters' hospitals up in `silver.hospitals`.

### 6. Run it

```bash
$ python -m lakehouse.jobs.build_silver
[silver] hospitals: published CMS version 2026-10-26
[silver] hrrp: published CMS version 2026-01-26
[silver] patients: merged batch up to 2026-12-09 19:02:..., quarantined 0 row(s)
[silver] encounters: merged batch up to 2026-12-09 19:02:..., quarantined 712 row(s)
```

### 7. Inspect

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")

# exactly one row per key
spark.sql("SELECT count(*), count(DISTINCT encounter_id) FROM silver.encounters").show()

# standardised values
spark.sql("SELECT condition, count(*) FROM silver.encounters GROUP BY 1 ORDER BY 2 DESC").show()
spark.sql("""SELECT condition_raw, primary_dx, condition FROM silver.encounters
             WHERE trim(coalesce(condition_raw, '')) = ''""").show(5)
spark.sql("SELECT sex, count(*) FROM silver.patients GROUP BY 1").show()

# typed CMS data
spark.sql("DESCRIBE silver.hrrp").show(30)
spark.sql("""SELECT condition, round(avg(predicted_rate), 2) AS avg_predicted,
                    sum(CAST(readmissions_too_few AS INT)) AS suppressed
             FROM silver.hrrp GROUP BY 1 ORDER BY 1""").show()
spark.sql("SELECT overall_rating, count(*) FROM silver.hospitals GROUP BY 1 ORDER BY 1").show()

# what got rejected and why
spark.sql("SELECT _dq_reason, count(*) FROM quarantine.encounters GROUP BY 1").show(truncate=False)
```

Then the full loop: generate, ingest, build silver, and confirm an encounter moved
from `admitted` to `discharged` in silver:

```bash
$ python -m lakehouse.source.generator --ticks 3
$ sleep 60 && python -m lakehouse.jobs.ingest_bronze && python -m lakehouse.jobs.build_silver
```

## Checkpoint

- `count(*) == count(DISTINCT encounter_id)` in `silver.encounters`.
- Conditions are the 6 HRRP codes or `OTHER`; sexes are `F`, `M` or `U`; facility ids
  are 6 characters.
- `silver.hrrp` has `DOUBLE` rates and `NULL` where CMS wrote `N/A`.
- Quarantine tables have reasons. `pytest` is green.

## Exercises

1. Write a test proving `latest_per_key` picks the later `_ingested_at` when two
   versions have the same `updated_at`.
2. Add a rule: encounters with a stay longer than a year are rejected
   (`implausible_length_of_stay`). Test first, then implement.
3. Rerun `build_silver` twice. Why does the second run do nothing for either style?
4. The hospital star rating changes between CMS releases, but silver only keeps the
   latest. Where would you look to chart a hospital's rating over time? (Hint:
   bronze keeps every snapshot.)

```bash
$ git add -A && git commit -m "Silver layer"
```

Next: [07 · Data quality →](07-data-quality.md)
