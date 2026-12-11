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
