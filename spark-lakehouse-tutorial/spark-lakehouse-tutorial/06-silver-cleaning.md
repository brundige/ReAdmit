# 06 · Silver: deduplicate, clean, validate

> **Goal:** turn raw bronze history into one clean, current row per entity, set bad
> rows aside with a reason, and unit-test every rule.

## Concepts

### What silver means

Silver tables answer *"what is the current, correct state of each customer / product
/ order / line item?"*:

- **Deduplicated:** one row per primary key: the latest version.
- **Standardised:** `" Pending"` → `pending`, `"usa"` → `US`, emails lower-cased.
- **Typed:** prices are `decimal(10,2)`, never strings or floats.
- **Validated:** rows that break a rule don't enter silver.

### Repair vs reject

Not every problem means "throw the row away":

| Problem | Decision | Why |
|---|---|---|
| Email isn't a valid address | **Repair**: set `email = NULL`, `email_valid = false` | The customer is real; their orders matter |
| Country is `"XX"` | **Repair**: `country = 'ZZ'` (ISO's "unknown") | Same |
| Order has no `customer_id` | **Reject** → quarantine | Can't attribute revenue to anyone |
| Quantity ≤ 0 | **Reject** → quarantine | Would corrupt revenue |

Rejected rows go to `quarantine.<entity>` with a `_dq_reason` like
`"non_positive_quantity;negative_price"`. Nothing disappears silently: someone can
review the quarantine, fix the source, and the next change flows through.

### Incremental processing

Silver reads only bronze rows with `_ingested_at` after its own watermark, keeps the
latest version per key within that batch, then **MERGEs** into silver:

- New key → insert.
- Existing key and the incoming row is at least as new → update.
- Existing key but the incoming row is *older* → ignore. This is what makes
  replays and duplicate bronze rows harmless.

### Pure functions = testable

All cleaning logic lives in `transform/cleaning.py` as plain DataFrame → DataFrame
functions. No tables, no S3. Unit tests build tiny DataFrames in memory and run in
seconds.

## Steps

### 1. Cleaning rules

**`src/lakehouse/transform/cleaning.py`**

```python
"""Pure cleaning functions: DataFrame in -> DataFrame(s) out.

Nothing here reads or writes tables, which makes every rule easy to unit
test with a tiny in-memory DataFrame (see tests/test_cleaning.py).
"""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

VALID_STATUSES = ["pending", "paid", "shipped", "delivered", "cancelled"]
EMAIL_REGEX = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"

# Messy country spellings -> ISO 3166 alpha-2
COUNTRY_ALIASES = {
    "us": "US", "usa": "US", "u.s.": "US", "u.s.a.": "US", "united states": "US",
    "gb": "GB", "uk": "GB", "u.k.": "GB", "united kingdom": "GB", "great britain": "GB",
    "de": "DE", "germany": "DE", "deutschland": "DE",
    "ca": "CA", "canada": "CA",
    "fr": "FR", "france": "FR",
}
KNOWN_COUNTRIES = sorted(set(COUNTRY_ALIASES.values()))


# --------------------------------------------------------------------------
# Generic helpers
# --------------------------------------------------------------------------
def latest_per_key(df: DataFrame, keys: list[str], order_col: str = "updated_at") -> DataFrame:
    """Keep only the newest version of each key.

    Bronze is append-only, so one order can appear many times (once per
    change). Ties on updated_at are broken by the latest ingestion.
    """
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc(), F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def split_valid(df: DataFrame, rules: dict[str, Column]) -> tuple[DataFrame, DataFrame]:
    """Split rows into (valid, rejected).

    rules maps a reason name to a condition that must be TRUE for a valid
    row. A NULL condition counts as a failure. Rejected rows get a
    `_dq_reason` column listing every rule they broke, e.g.
    "invalid_email;missing_country".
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


def normalize_country(col: Column) -> Column:
    mapping = F.create_map(*[F.lit(x) for kv in COUNTRY_ALIASES.items() for x in kv])
    key = F.lower(F.trim(col))
    return F.coalesce(mapping[key], F.when(F.upper(key).isin(KNOWN_COUNTRIES), F.upper(key)))


BRONZE_META = ["_batch_id", "_source"]


# --------------------------------------------------------------------------
# Per-entity cleaning
# --------------------------------------------------------------------------
def clean_customers(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    # Two kinds of fixes:
    #  * REPAIR  - the row is still useful: fix it and flag it
    #             (bad email -> NULL + email_valid=false, unknown country -> 'ZZ')
    #  * REJECT  - the row is unusable: send it to quarantine (no customer_id)
    email = F.lower(F.trim("email"))
    email_ok = F.coalesce(email.rlike(EMAIL_REGEX), F.lit(False))
    cleaned = (
        df.drop(*BRONZE_META)
        .withColumn("email_valid", email_ok)
        .withColumn("email", F.when(email_ok, email))
        .withColumn("full_name", F.initcap(F.trim("full_name")))
        .withColumn("country_raw", F.col("country"))
        .withColumn("country", F.coalesce(normalize_country(F.col("country")), F.lit("ZZ")))
    )
    return split_valid(cleaned, {
        "missing_customer_id": F.col("customer_id").isNotNull(),
    })


def clean_products(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    cleaned = (
        df.drop(*BRONZE_META)
        .withColumn("sku", F.upper(F.trim("sku")))
        .withColumn("name", F.trim("name"))
        .withColumn("category", F.lower(F.trim("category")))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
    )
    return split_valid(cleaned, {
        "missing_product_id": F.col("product_id").isNotNull(),
        "missing_sku": F.col("sku").isNotNull() & (F.col("sku") != ""),
        "negative_price": F.col("unit_price") >= 0,
    })


def clean_orders(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    cleaned = (
        df.drop(*BRONZE_META)
        .withColumn("status", F.lower(F.trim("status")))
    )
    return split_valid(cleaned, {
        "missing_order_id": F.col("order_id").isNotNull(),
        "missing_customer_id": F.col("customer_id").isNotNull(),
        "missing_order_ts": F.col("order_ts").isNotNull(),
        "invalid_status": F.col("status").isin(VALID_STATUSES),
    })


def clean_order_items(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    cleaned = (
        df.drop(*BRONZE_META)
        .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
    )
    return split_valid(cleaned, {
        "missing_order_id": F.col("order_id").isNotNull(),
        "missing_product_id": F.col("product_id").isNotNull(),
        "non_positive_quantity": F.col("quantity") > 0,
        "negative_price": F.col("unit_price") >= 0,
    })


CLEANERS = {
    "customers": clean_customers,
    "products": clean_products,
    "orders": clean_orders,
    "order_items": clean_order_items,
}
```

Highlights:

- **`latest_per_key`** uses a window function: number each key's versions newest
  first, keep row 1. The tie-breaker on `_ingested_at` handles identical
  `updated_at` values.
- **`split_valid`** evaluates every rule, collects the names of the failed ones in
  an array, and splits on whether it's empty. `coalesce(cond, False)` makes a `NULL`
  result (e.g. `NULL > 0`) count as a failure. SQL's three-valued logic would
  otherwise let it slip through `where(~cond)`.
- **`normalize_country`** builds a Spark map literal from the Python dict and looks
  each value up: one expression, no UDF. Prefer built-in functions over Python UDFs:
  UDFs ship every row to a Python process and are much slower.

### 2. Unit tests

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
from datetime import datetime

from lakehouse.transform import cleaning

T1 = datetime(2026, 1, 1, 10, 0, 0)
T2 = datetime(2026, 1, 1, 11, 0, 0)


def test_latest_per_key_keeps_newest_version(spark):
    df = spark.createDataFrame(
        [(1, "pending", T1, T1), (1, "paid", T2, T2), (2, "pending", T1, T1)],
        "order_id long, status string, updated_at timestamp, _ingested_at timestamp",
    )
    result = {r.order_id: r.status for r in cleaning.latest_per_key(df, ["order_id"]).collect()}
    assert result == {1: "paid", 2: "pending"}


def test_clean_customers_repairs_and_rejects(spark):
    df = spark.createDataFrame(
        [
            (1, "  Ana.Kim@Example.com ", "ana kim", "usa", T1, T1, T1, "b", "s"),
            (2, "not-an-email", "ben lee", "Germany", T1, T1, T1, "b", "s"),
            (3, "c@example.com", "chen", "XX", T1, T1, T1, "b", "s"),
            (None, "d@example.com", "dara", "US", T1, T1, T1, "b", "s"),
        ],
        "customer_id long, email string, full_name string, country string, "
        "created_at timestamp, updated_at timestamp, _ingested_at timestamp, "
        "_batch_id string, _source string",
    )
    valid, rejected = cleaning.clean_customers(df)
    rows = {r.customer_id: r for r in valid.collect()}

    assert rows[1].email == "ana.kim@example.com" and rows[1].email_valid
    assert rows[1].country == "US" and rows[1].full_name == "Ana Kim"
    assert rows[2].email is None and not rows[2].email_valid and rows[2].country == "DE"
    assert rows[3].country == "ZZ"
    assert [r._dq_reason for r in rejected.collect()] == ["missing_customer_id"]


def test_clean_orders_normalizes_status_and_rejects_bad_rows(spark):
    df = spark.createDataFrame(
        [
            (1, 10, " Pending", T1, T1, T1, T1, "b", "s"),
            (2, None, "paid", T1, T1, T1, T1, "b", "s"),
            (3, 11, "lost", T1, T1, T1, T1, "b", "s"),
        ],
        "order_id long, customer_id long, status string, order_ts timestamp, "
        "created_at timestamp, updated_at timestamp, _ingested_at timestamp, "
        "_batch_id string, _source string",
    )
    valid, rejected = cleaning.clean_orders(df)
    assert [(r.order_id, r.status) for r in valid.collect()] == [(1, "pending")]
    reasons = {r.order_id: r._dq_reason for r in rejected.collect()}
    assert reasons == {2: "missing_customer_id", 3: "invalid_status"}


def test_clean_order_items_lists_every_broken_rule(spark):
    df = spark.createDataFrame(
        [(1, 1, None, -1, "-5.00", T1, T1, T1, "b", "s")],
        "order_item_id long, order_id long, product_id long, quantity int, unit_price string, "
        "created_at timestamp, updated_at timestamp, _ingested_at timestamp, "
        "_batch_id string, _source string",
    )
    _, rejected = cleaning.clean_order_items(df)
    assert rejected.first()._dq_reason == "missing_product_id;non_positive_quantity;negative_price"
```

Run them: right-click `tests` → **Run 'pytest in tests'**, or:

```bash
$ pytest -q tests/test_cleaning.py
```

The session-scoped fixture starts Spark once for the whole test run (~10 s), then
every test takes milliseconds.

### 3. A temporary quality-check stub

The silver job calls `check_silver(...)`, which you'll write properly in chapter 07.
For now create a stub so the job runs:

```python
# src/lakehouse/quality/silver_checks.py   (temporary, replaced in chapter 07)
def check_silver(spark, entity):
    pass
```

### 4. The silver job

**`src/lakehouse/jobs/build_silver.py`**

```python
"""Silver: deduplicate, clean, validate and upsert bronze data.

For each entity:
  1. read bronze rows ingested since the last silver run (_ingested_at watermark)
  2. keep the latest version per primary key
  3. clean + validate -> valid rows and rejected rows
  4. MERGE valid rows into silver.<entity>, append rejects to quarantine.<entity>
  5. run data-quality checks on the silver table (chapter 07)
  6. advance the watermark

Run:  python -m lakehouse.jobs.build_silver
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse.config import SOURCE_TABLES
from lakehouse.ops import tables, watermarks
from lakehouse.quality.silver_checks import check_silver
from lakehouse.spark import get_spark
from lakehouse.transform.cleaning import CLEANERS, latest_per_key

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


def main() -> None:
    spark = get_spark("build_silver")
    watermarks.ensure_table(spark)
    for entity, keys in SOURCE_TABLES.items():
        build_entity(spark, entity, keys)
    spark.stop()


if __name__ == "__main__":
    main()
```

Order matters: merge → quarantine → checks → **then** watermark. If anything fails,
the watermark doesn't move and the next run reprocesses the same bronze rows, which
the version-guarded MERGE makes safe.

### 5. Run it

```bash
$ python -m lakehouse.jobs.build_silver
```

```text
[silver] customers: merged batch up to 2026-12-09 15:03:40.1..., quarantined 0 row(s)
[silver] products: ...
[silver] orders: merged batch up to ..., quarantined 4 row(s)
[silver] order_items: merged batch up to ..., quarantined 9 row(s)
```

### 6. Inspect

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")

# exactly one row per key
spark.sql("SELECT count(*), count(DISTINCT order_id) FROM silver.orders").show()

# clean values only
spark.sql("SELECT status, count(*) FROM silver.orders GROUP BY 1").show()
spark.sql("SELECT country, count(*) FROM silver.customers GROUP BY 1").show()
spark.sql("SELECT country_raw, country FROM silver.customers WHERE country_raw <> country").show()

# what got rejected and why
spark.sql("SELECT _dq_reason, count(*) FROM quarantine.order_items GROUP BY 1").show(truncate=False)
spark.sql("SELECT _dq_reason, count(*) FROM quarantine.orders GROUP BY 1").show(truncate=False)
```

Then the full loop: generate → ingest → silver, and confirm an order's status moved
forward in silver:

```bash
$ python -m lakehouse.source.generator --ticks 5
$ sleep 60 && python -m lakehouse.jobs.ingest_bronze && python -m lakehouse.jobs.build_silver
```

## Checkpoint

- `count(*) == count(DISTINCT order_id)` in `silver.orders`.
- Only the five valid statuses appear; countries are ISO codes or `ZZ`.
- Quarantine tables have reasons.
- `pytest` is green.

## Exercises

1. Write a test proving `latest_per_key` picks the later `_ingested_at` when two
   versions have the same `updated_at`.
2. Add a rule: products with an empty `name` are rejected (`missing_name`). Test
   first, then implement.
3. Run `build_silver` twice in a row. Why does the second run do nothing?

```bash
$ git add -A && git commit -m "Silver layer"
```

Next: [07 · Data quality →](07-data-quality.md)
