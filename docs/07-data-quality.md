# 07 · Data quality

> **Goal:** build a small data-quality framework, attach checks to every silver
> table, record results over time, and make the pipeline stop when an important
> assumption breaks.

## Concepts

Chapter 06 validated individual **rows** (is the discharge after the admission?).
Data-quality checks validate **tables** and **assumptions**:

- Is `encounter_id` still unique in silver? (If not, the MERGE logic has a bug.)
- Does every encounter point to a hospital that exists in the CMS file?
- Did CMS send a suspiciously small hospital file (a truncated download)?
- Are the HRRP rates still percentages, or did CMS switch to fractions?

### Severity

| Severity | Meaning | Example |
|---|---|---|
| `error` | Downstream would be wrong. **Stop the pipeline.** | Duplicate primary keys; fewer than 1,000 hospitals in the CMS file |
| `warn` | Worth knowing, not worth stopping for. Record it and continue. | Some encounters reference patients we haven't ingested yet |

Choosing severities is a judgement call you'll revisit. Too many `error`s and the
pipeline is always red, so people stop looking. Too many `warn`s and nobody notices
real problems.

### Results as data

Every check result is appended to `ops.dq_results`. That turns quality into
something you can chart: in chapter 11 you'll build a pipeline-health dashboard.

> Mature tools in this space: **Great Expectations**, **Soda**, **dbt tests**,
> **Deequ**. Writing a small version yourself first shows you what they do under the
> hood. The ideas map one-to-one.

## Steps

### 1. The framework

**`src/lakehouse/quality/checks.py`**

```python
"""A tiny data-quality framework.

A Check is a name, a severity and a function that returns the *violating*
rows of a DataFrame. A check passes when it returns zero rows.

  severity="error" -> the job fails (bad data must not flow downstream)
  severity="warn"  -> recorded and printed, but the job continues

Every result is appended to ops.dq_results so you can chart data quality
over time in Superset.
"""
import uuid
from dataclasses import dataclass
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.ops import tables

RESULTS_TABLE = "ops.dq_results"


class DataQualityError(Exception):
    pass


@dataclass(frozen=True)
class Check:
    name: str
    violations: Callable[[DataFrame], DataFrame]
    severity: str = "error"


# ---------------------------------------------------------------- checks --
def not_null(col: str, severity: str = "error") -> Check:
    return Check(f"not_null({col})", lambda df: df.where(F.col(col).isNull()), severity)


def unique(*cols: str, severity: str = "error") -> Check:
    return Check(
        f"unique({','.join(cols)})",
        lambda df: df.groupBy(*cols).count().where("count > 1"),
        severity,
    )


def accepted_values(col: str, values: list, severity: str = "error") -> Check:
    return Check(
        f"accepted_values({col})",
        lambda df: df.where(F.col(col).isNull() | ~F.col(col).isin(values)),
        severity,
    )


def expression(name: str, condition_sql: str, severity: str = "error") -> Check:
    """Rows where the SQL condition is not TRUE are violations."""
    return Check(name, lambda df: df.where(f"NOT coalesce(({condition_sql}), false)"), severity)


def relationship(col: str, parent: DataFrame, parent_col: str, severity: str = "warn") -> Check:
    """Every non-null df.col must exist in parent.parent_col (no orphans)."""
    keys = parent.select(F.col(parent_col).alias("_parent_key")).distinct()
    return Check(
        f"relationship({col})",
        lambda df: df.where(F.col(col).isNotNull())
                     .join(keys, F.col(col) == F.col("_parent_key"), "left_anti"),
        severity,
    )


def min_rows(n: int, severity: str = "error") -> Check:
    def violations(df: DataFrame) -> DataFrame:
        count = df.count()
        return df.sparkSession.createDataFrame([(count,)], "row_count long").where(f"row_count < {n}")
    return Check(f"min_rows({n})", violations, severity)


def fresh_within(ts_col: str, minutes: int, severity: str = "warn") -> Check:
    def violations(df: DataFrame) -> DataFrame:
        latest = df.agg(F.max(ts_col).alias("latest"))
        return latest.where(
            F.col("latest").isNull()
            | (F.col("latest") < F.current_timestamp() - F.expr(f"INTERVAL {minutes} MINUTES"))
        )
    return Check(f"fresh_within({ts_col},{minutes}m)", violations, severity)


# ---------------------------------------------------------------- runner --
def run_checks(spark: SparkSession, table: str, df: DataFrame, checks: list[Check]) -> None:
    run_id = str(uuid.uuid4())
    results = []
    for check in checks:
        failed = check.violations(df).count()
        results.append((run_id, table, check.name, check.severity, failed == 0, failed))
        status = "PASS" if failed == 0 else ("FAIL" if check.severity == "error" else "WARN")
        print(f"  [dq] {status:4} {table:28} {check.name:40} violations={failed}")

    result_df = spark.createDataFrame(
        results,
        "run_id string, table_name string, check_name string, severity string, "
        "passed boolean, failed_rows long",
    ).withColumn("checked_at", F.current_timestamp())
    tables.append(result_df, RESULTS_TABLE)

    errors = [r for r in results if r[3] == "error" and not r[4]]
    if errors:
        names = ", ".join(r[2] for r in errors)
        raise DataQualityError(f"{table}: {len(errors)} check(s) failed: {names}")
```

The core idea is one abstraction: **a check is a function that returns the violating
rows.** Zero rows means pass. That makes checks easy to write, easy to debug (run
`check.violations(df).show()` to *see* the bad rows), and easy to test.

### 2. Checks for silver

Replace the stub from chapter 06:

**`src/lakehouse/quality/silver_checks.py`**

```python
"""Data-quality checks for each silver table."""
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
```

Worth noticing:

- **`min_rows(1000)` on hospitals** catches a truncated or wrong file *before* it
  replaces a good silver table. This is a "volume" check, one of the most useful
  kinds for file feeds.
- **`rates_are_percentages`** encodes an assumption about CMS's format. If CMS ever
  changes it, you find out from a red task, not from a dashboard showing 0.2 % rates.
- **The `relationship` checks are `warn`.** An encounter can legitimately arrive
  before its patient row (different tables, same run), or a dirty facility id that
  couldn't be repaired. We want to *see* orphans, not block on them.

### 3. Tests for the framework

**`tests/test_checks.py`**

```python
from lakehouse.quality import checks as c


def test_checks_find_violations(spark):
    df = spark.createDataFrame(
        [(1, "paid", 5), (1, "paid", -1), (2, None, 3)],
        "id long, status string, qty int",
    )
    assert c.unique("id").violations(df).count() == 1
    assert c.not_null("status").violations(df).count() == 1
    assert c.accepted_values("status", ["paid"]).violations(df).count() == 1
    assert c.expression("qty_positive", "qty > 0").violations(df).count() == 1
    assert c.min_rows(10).violations(df).count() == 1
    assert c.min_rows(3).violations(df).count() == 0


def test_relationship_finds_orphans(spark):
    child = spark.createDataFrame([(1,), (2,), (None,)], "customer_id long")
    parent = spark.createDataFrame([(1,)], "customer_id long")
    assert c.relationship("customer_id", parent, "customer_id").violations(child).count() == 1
```

```bash
$ pytest -q
```

### 4. Run silver with checks

EHR checks run when there's new data, so generate some first:

```bash
$ python -m lakehouse.source.generator --ticks 2
$ sleep 60 && python -m lakehouse.jobs.ingest_bronze && python -m lakehouse.jobs.build_silver
```

```text
  [dq] PASS silver.encounters            not_null(encounter_id)                   violations=0
  [dq] PASS silver.encounters            unique(encounter_id)                     violations=0
  [dq] PASS silver.encounters            accepted_values(condition)               violations=0
  [dq] PASS silver.encounters            discharge_after_admit                    violations=0
  [dq] WARN silver.encounters            relationship(patient_id)                 violations=3
  [dq] PASS silver.encounters            relationship(facility_id)                violations=0
```

`relationship(facility_id)` passing is worth a moment: thanks to the CCN padding
in chapter 06, every repaired `10001` now matches `010001` in the CMS file. Comment
out the `normalize_ccn` line, rebuild, and watch it turn into a warning.

CMS checks run when a new version is published. To run them now, reset the CMS silver
watermark (chapter 12 explains this in depth):

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")
spark.sql("DELETE FROM ops.watermarks WHERE pipeline = 'silver' AND entity LIKE 'cms_%'")
```

```bash
$ python -m lakehouse.jobs.build_silver
```

### 5. Query the history

```python
spark.sql("""
  SELECT table_name, check_name, severity, passed, failed_rows, checked_at
  FROM ops.dq_results
  ORDER BY checked_at DESC
""").show(30, truncate=False)
```

### 6. See it fail (on purpose)

In `silver_checks.py`, change the hospitals volume check to something impossible:

```python
c.min_rows(100000),
```

Reset the CMS watermark again (step 4) and run `build_silver`. The job raises
`DataQualityError: silver.hospitals: 1 check(s) failed: min_rows(100000)` and exits
non-zero. In chapter 10 that turns an Airflow task red. Revert and re-run: the
watermark didn't move, so the same snapshot is reprocessed and passes.

## Checkpoint

- `ops.dq_results` has rows for all four silver tables.
- You've seen a `FAIL` stop the job and a re-run recover.

## Exercises

1. Add `fresh_within("updated_at", 120)` to encounters. When would it warn?
2. Write a check `no_future_admissions`: `admit_ts <= current_timestamp()`.
3. Add a **reconciliation** check on HRRP: for rows where both are present,
   `cms_readmissions / cms_discharges * 100` should be "close" to `predicted_rate`.
   How close is close? What does a big gap tell you?
4. For the CMS tables the checks run *after* the atomic replace, so a bad file is
   briefly live. Look up **write-audit-publish** with Iceberg branches (chapter 12).

```bash
$ git add -A && git commit -m "Data quality"
```

Next: [08 · Gold: modeling →](08-gold-modeling.md)
