# 08 · Gold: modeling readmissions

> **Goal:** model silver into a star schema (dimensions plus an encounter fact that
> knows whether each stay led to a readmission) and a mart that puts **your**
> readmission rates next to **CMS's** for every hospital and condition.

## Concepts

### Star schema

Analysts ask questions in business terms: readmission rate *by* hospital, *by*
condition, *by* month. A **star schema** puts the events in the middle and the
descriptive context around them:

```mermaid
erDiagram
    fct_encounters }o--|| dim_hospital : facility_id
    fct_encounters }o--|| dim_patient : patient_id
    fct_encounters }o--|| dim_condition : condition
    fct_encounters }o--|| dim_date : admit_date_key
    fct_encounters {
        bigint encounter_id PK
        bigint patient_id FK
        string facility_id FK
        string condition FK
        int admit_date_key FK
        timestamp discharge_ts
        int length_of_stay_days
        boolean is_index_stay
        boolean readmitted_30d
        int days_to_readmission
    }
    dim_hospital {
        string facility_id PK
        string facility_name
        string state
        int overall_rating
    }
    dim_patient {
        bigint patient_id PK
        string sex
        int birth_year
        string zip3
    }
    dim_condition {
        string condition PK
        string condition_name
        boolean is_hrrp
    }
    dim_date {
        int date_key PK
        date date
        string month_name
    }
```

- **Grain** of the fact: **one row per hospital stay (encounter)**. Every column must
  be true at that grain.
- `dim_hospital` comes from **real CMS data**, while the fact comes from the
  **synthetic EHR**. The star joins them on `facility_id`, which is why the CCN
  repair in silver mattered.

### The readmission definition

Simplified from the CMS methodology:

| Term | Rule |
|---|---|
| **Index stay** | A discharge for one of the 6 HRRP conditions, alive, not transferred out, not against medical advice (AMA), not to hospice |
| **Readmission** | The patient's **next** admission, to **any** hospital, for **any** reason, within **30 days** of the index discharge |
| **Rate** | readmissions ÷ index stays |

(Real HRRP also restricts to Medicare patients aged 65+, excludes planned
readmissions, and *risk-adjusts* for how sick each hospital's patients are. That's
what CMS's "expected" rate is for. Exercise 3 adds the age rule.)

### Two subtle problems

**1. Late-arriving facts.** Today's admission can turn a stay from last month into a
readmission. A stay's `readmitted_30d` isn't final when the stay is written. So when
any encounter of a patient changes, gold recomputes **all of that patient's
stays** and MERGEs them. Incremental, but at patient level rather than row level.

**2. Open windows (right-censoring).** A patient discharged five days ago hasn't had
30 days to be readmitted yet. Count them and rates look too good. The mart only
counts index stays whose 30-day window has **closed** (discharged at least 30 days
before the latest data).

### Privacy in gold

`dim_patient` keeps only `sex`, `birth_year` and a 3-digit zip: no names, no MRN,
no full birth date. Gold is what analysts and dashboards see, so it holds only what
they need (**data minimisation**). Identifiers stay in silver, where access can be
locked down (chapter 15).

### Marts

`mart_readmissions` is pre-aggregated per hospital × condition × discharge month, with
CMS's predicted rate, expected rate and excess readmission ratio joined on. Dashboards
read this small table; the star schema stays available for ad-hoc questions.

| Table | Refresh | Why |
|---|---|---|
| `dim_*` | Rebuild each run | Small; simplest correct approach |
| `fct_encounters` | **Incremental MERGE** per affected patient | Grows forever |
| `mart_readmissions` | Rebuild from the fact | Small aggregate; also must move its 30-day cut-off every run |

## Steps

### 1. Models as pure functions

**`src/lakehouse/model/star.py`**

```python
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
```

Look closely at `fct_encounters`:

- `F.lead(...)` over a window *per patient ordered by admission* gives every stay its
  patient's **next** stay. That single window function is the whole readmission
  algorithm.
- Cancelled stays are kept in the fact (so a cancellation updates the row) but are
  excluded from the window, so they can never count as the "next admission".
- `days_to_next` compares **dates**, not timestamps: "within 30 days" in HRRP is
  calendar days.

### 2. Tests

The edge cases are where readmission logic goes wrong, so they're all tested:
another hospital (counts), day 31 (doesn't), death (not an index stay), a cancelled
visit (ignored), an open window (excluded from the mart).

**`tests/test_star.py`**

```python
from datetime import date, datetime, timedelta

from lakehouse.model import star

D0 = datetime(2026, 3, 1, 10, 0)


def day(n: int, hour: int = 10) -> datetime:
    return D0 + timedelta(days=n, hours=hour - 10)


ENC_SCHEMA = ("encounter_id long, patient_id long, facility_id string, condition string, "
              "primary_dx string, status string, discharge_disposition string, "
              "admit_ts timestamp, discharge_ts timestamp, updated_at timestamp")


def encounters(spark, rows):
    return spark.createDataFrame([(*r, D0) for r in rows], ENC_SCHEMA)


def patients(spark):
    return spark.createDataFrame([(p, date(1950, 1, 1)) for p in range(1, 6)],
                                 "patient_id long, birth_date date")


def test_readmission_flags(spark):
    rows = [
        # patient 1: HF stay, back 10 days after discharge at ANOTHER hospital -> readmission
        (1, 1, "010001", "HF", "I50.9", "discharged", "home", day(0), day(4)),
        (2, 1, "010005", "PN", "J18.9", "discharged", "home", day(14), day(18)),
        # patient 2: back after 31 days -> not a 30-day readmission
        (3, 2, "010001", "AMI", "I21.4", "discharged", "home", day(0), day(3)),
        (4, 2, "010001", "AMI", "I21.4", "admitted", None, day(34), None),
        # patient 3: died -> not an index stay; cancelled visit never counts as "next"
        (5, 3, "010001", "HF", "I50.9", "discharged", "expired", day(0), day(2)),
        (6, 4, "010001", "COPD", "J44.1", "discharged", "home", day(0), day(2)),
        (7, 4, "010001", "COPD", "J44.1", "cancelled", None, day(5), None),
        # patient 5: OTHER condition is never an index stay
        (8, 5, "010001", "OTHER", "A41.9", "discharged", "home", day(0), day(2)),
    ]
    fct = {r.encounter_id: r for r in star.fct_encounters(encounters(spark, rows), patients(spark)).collect()}

    assert fct[1].is_index_stay and fct[1].readmitted_30d
    assert fct[1].days_to_readmission == 10 and fct[1].readmission_encounter_id == 2
    assert fct[3].is_index_stay and not fct[3].readmitted_30d          # 31 days
    assert not fct[5].is_index_stay                                    # expired
    assert fct[6].is_index_stay and not fct[6].readmitted_30d          # cancelled visit ignored
    assert fct[7].status == "cancelled"                                # still in the fact
    assert not fct[8].is_index_stay
    assert fct[1].length_of_stay_days == 4 and fct[1].age_at_admit == 76


def test_mart_excludes_open_windows_and_joins_cms(spark):
    rows = [
        (1, 1, "010001", "HF", "I50.9", "discharged", "home", day(0), day(4)),
        (2, 1, "010001", "HF", "I50.9", "discharged", "home", day(10), day(12)),   # readmission
        (3, 2, "010001", "HF", "I50.9", "discharged", "home", day(1), day(5)),
        (4, 3, "010001", "HF", "I50.9", "discharged", "home", day(60), day(62)),   # window still open
    ]
    fct = star.fct_encounters(encounters(spark, rows), patients(spark))
    hospitals = spark.createDataFrame(
        [("010001", "SOUTHEAST HEALTH", "AL", "Proprietary", 4)],
        "facility_id string, facility_name string, state string, hospital_ownership string, "
        "overall_rating int")
    hrrp = spark.createDataFrame(
        [("010001", "HF", 20.57, 20.10, 1.0233, 653, 136, date(2021, 7, 1), date(2024, 6, 30))],
        "facility_id string, condition string, predicted_rate double, expected_rate double, "
        "excess_readmission_ratio double, cms_discharges int, cms_readmissions int, "
        "period_start date, period_end date")

    mart = star.mart_readmissions(fct, hospitals, hrrp, as_of="2026-05-05").collect()
    assert len(mart) == 1
    m = mart[0]
    # stays 1, 2, 3 are observable (stay 2 itself is an index stay too); stay 4 is too recent
    assert m.index_stays == 3 and m.readmissions_30d == 1 and m.observed_rate == 33.33
    assert m.cms_predicted_rate == 20.57 and m.facility_name == "SOUTHEAST HEALTH"
    assert m.discharge_month == date(2026, 3, 1)


def test_dim_date_and_condition(spark):
    d = star.dim_date(spark, "2026-01-01", "2026-01-07").collect()
    assert len(d) == 7 and d[0].date_key == 20260101 and d[0].day_name == "Thursday"
    conds = {r.condition: r for r in star.dim_condition(spark).collect()}
    assert conds["HIP_KNEE"].hrrp_measure == "READM-30-HIP-KNEE-HRRP" and not conds["OTHER"].is_hrrp
```

```bash
$ pytest -q tests/test_star.py
```

### 3. The gold job

**`src/lakehouse/jobs/build_gold.py`**

```python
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
```

### 4. Run it

```bash
$ python -m lakehouse.jobs.build_gold
[gold] fct_encounters: recomputed 21043 patient(s), up to 2026-12-09 19:05:...
[gold] mart_readmissions: rebuilt as of 2026-12-09
```

The first run recomputes every patient; later runs only touch patients with new
activity.

### 5. Ask the questions

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")

# Our rate vs CMS's predicted rate, per condition, across all 50 hospitals
spark.sql("""
  SELECT condition,
         sum(index_stays)                                         AS index_stays,
         round(100 * sum(readmissions_30d) / sum(index_stays), 2) AS our_rate,
         round(avg(cms_predicted_rate), 2)                        AS cms_predicted
  FROM gold.mart_readmissions
  GROUP BY condition ORDER BY condition
""").show()

# Hospitals CMS penalises (ERR > 1) vs the ones it doesn't: does our data agree?
spark.sql("""
  SELECT condition,
         cms_excess_readmission_ratio > 1                         AS cms_says_excess,
         round(100 * sum(readmissions_30d) / sum(index_stays), 2) AS our_rate
  FROM gold.mart_readmissions
  WHERE cms_excess_readmission_ratio IS NOT NULL
  GROUP BY 1, 2 ORDER BY 1, 2
""").show()

# How fast do patients come back?
spark.sql("""
  SELECT days_to_readmission, count(*) AS readmissions
  FROM gold.fct_encounters WHERE readmitted_30d
  GROUP BY 1 ORDER BY 1
""").show(31)
```

Because the simulator uses each hospital's real predicted rate, `our_rate` should
land close to `cms_predicted` for each condition, typically a few points *above* it.
The simulator also brings random existing patients back for unrelated stays, and
under HRRP's all-cause rule those count as readmissions too (just like in real
life). If the numbers are wildly off, you have a bug: the simulation is a
**known-answer test** for the whole pipeline.

## Checkpoint

- `gold.dim_hospital`, `dim_patient`, `dim_condition`, `dim_date`, `fct_encounters`
  and `mart_readmissions` exist.
- `count(*) == count(DISTINCT encounter_id)` on the fact.
- `our_rate` per condition is in the same ballpark as CMS's predicted rate, and
  ranks the same way (HIP_KNEE lowest, HF among the highest).

## Exercises

1. **Reconcile.** Count index stays and readmissions straight from `silver.encounters`
   with SQL (no fact table) and compare with the mart totals. They must match.
2. **Late-arriving facts.** Find a stay with `readmitted_30d = false` that was
   discharged in the last week. Run the generator and pipeline for a few simulated
   days. Did it flip? Why can't the mart count it yet?
3. **Medicare age rule.** Add `age_at_admit >= 65` to the index-stay definition and
   compare rates before and after. Make it a parameter and test it.
4. **SCD Type 2 for hospitals.** Build `dim_hospital_history` from
   `bronze.cms_hospitals` (every snapshot) with `valid_from`, `valid_to` and
   `is_current`, so you can see a hospital's star rating change across CMS releases.

```bash
$ git add -A && git commit -m "Gold layer"
```

Next: [09 · Serving with Trino →](09-serving-trino.md)
