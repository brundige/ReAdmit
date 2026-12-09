# 07 · Data quality

> **Goal:** build a small data-quality framework, attach checks to every silver
> table, record results over time, and make the pipeline stop when an important
> assumption breaks.

## Concepts

Chapter 06 validated individual **rows** (is this quantity positive?). Data quality
checks validate **tables** and **assumptions**:

- Is `order_id` still unique in silver? (If not, the MERGE logic has a bug.)
- Does every order point to a customer that exists?
- Is the newest data from today, or did ingestion silently stop?
- Did a run produce zero rows?

### Severity

| Severity | Meaning | Example |
|---|---|---|
| `error` | Downstream would be wrong. **Stop the pipeline.** | Duplicate primary keys |
| `warn` | Worth knowing, not worth stopping for. Record it and continue. | Some orders reference customers we haven't ingested yet |

Choosing severities is a judgement call you'll revisit. Too many `error`s and the
pipeline is always red, so people stop looking. Too many `warn`s and nobody notices
real problems.

### Results as data

Every check result is appended to `ops.dq_results`. That turns quality into
something you can chart: in chapter 11 you'll build a dashboard of failed checks
over time.

> Mature tools in this space: **Great Expectations**, **Soda**, **dbt tests**,
> **Deequ**. Writing a small version yourself first shows you what they do under
> the hood. The ideas map one-to-one.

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
from lakehouse.transform.cleaning import VALID_STATUSES


def _checks_for(spark: SparkSession, entity: str) -> list[c.Check]:
    if entity == "customers":
        return [
            c.not_null("customer_id"), c.unique("customer_id"),
            c.expression("country_is_iso2", "length(country) = 2"),
            c.expression("mostly_valid_emails", "email_valid", severity="warn"),
        ]
    if entity == "products":
        return [
            c.not_null("product_id"), c.unique("product_id"), c.unique("sku", severity="warn"),
            c.expression("price_non_negative", "unit_price >= 0"),
        ]
    if entity == "orders":
        checks = [
            c.not_null("order_id"), c.unique("order_id"),
            c.accepted_values("status", VALID_STATUSES),
        ]
        if tables.table_exists(spark, "silver.customers"):
            checks.append(c.relationship("customer_id", spark.table("silver.customers"), "customer_id"))
        return checks
    if entity == "order_items":
        checks = [
            c.not_null("order_item_id"), c.unique("order_item_id"),
            c.expression("quantity_positive", "quantity > 0"),
        ]
        if tables.table_exists(spark, "silver.orders"):
            checks.append(c.relationship("order_id", spark.table("silver.orders"), "order_id"))
        if tables.table_exists(spark, "silver.products"):
            checks.append(c.relationship("product_id", spark.table("silver.products"), "product_id"))
        return checks
    raise ValueError(f"unknown entity {entity}")


def check_silver(spark: SparkSession, entity: str) -> None:
    table = f"silver.{entity}"
    c.run_checks(spark, table, spark.table(table), _checks_for(spark, entity))
```

Notice the `relationship` checks are `warn`, not `error`. An order can legitimately
arrive before its customer (different tables, ingested in the same run, or a
quarantined customer). We want to *see* orphans, not block on them.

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

The quality checks only run when there's new data, so generate some first:

```bash
$ python -m lakehouse.source.generator --ticks 3
$ sleep 60 && python -m lakehouse.jobs.ingest_bronze && python -m lakehouse.jobs.build_silver
```

```text
  [dq] PASS silver.orders                not_null(order_id)                       violations=0
  [dq] PASS silver.orders                unique(order_id)                         violations=0
  [dq] PASS silver.orders                accepted_values(status)                  violations=0
  [dq] PASS silver.orders                relationship(customer_id)                violations=0
  ...
  [dq] WARN silver.order_items           relationship(order_id)                   violations=7
```

That `WARN` is real: line items whose order was quarantined (no customer) are
orphans. Exactly the kind of thing you want surfaced.

### 5. Query the history

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")
spark.sql("""
  SELECT table_name, check_name, severity, passed, failed_rows, checked_at
  FROM ops.dq_results
  ORDER BY checked_at DESC
""").show(30, truncate=False)
```

### 6. See it fail (on purpose)

In `silver_checks.py`, temporarily remove `"cancelled"` from the accepted statuses:

```python
c.accepted_values("status", ["pending", "paid", "shipped", "delivered"]),
```

Generate data, ingest, build silver. The job raises
`DataQualityError: silver.orders: 1 check(s) failed: accepted_values(status)` and
exits non-zero. In chapter 10 that's what turns an Airflow task red. Revert the
change and re-run; because the watermark didn't move, the same batch is reprocessed
and passes.

## Checkpoint

- `ops.dq_results` has rows for every silver table.
- You've seen a `FAIL` stop the job and a re-run recover.

## Exercises

1. Add `fresh_within("updated_at", 120)` to orders. When would it warn?
2. Write a check `no_future_orders`: `order_ts <= current_timestamp()`.
3. The checks run *after* the MERGE, so bad data is briefly visible in silver before
   the job fails. Look up the **write-audit-publish** pattern with Iceberg branches
   (chapter 12 discusses it). How would it fix this?

```bash
$ git add -A && git commit -m "Data quality"
```

Next: [08 · Gold: modeling →](08-gold-modeling.md)
