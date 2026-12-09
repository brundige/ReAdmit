# 08 · Gold: dimensional modeling

> **Goal:** model silver into a star schema (dimensions + a fact table) and a small
> aggregated mart that dashboards read.

## Concepts

### Why model at all?

Silver mirrors how the *application* stores data. Analysts ask questions in business
terms: revenue by category by week, customers by country. A **star schema** puts the
measurable events in the middle and the descriptive context around them:

```mermaid
erDiagram
    fct_order_items }o--|| dim_customer : customer_id
    fct_order_items }o--|| dim_product : product_id
    fct_order_items }o--|| dim_date : date_key
    fct_order_items {
        bigint order_item_id PK
        bigint order_id
        bigint customer_id FK
        bigint product_id FK
        int date_key FK
        string status
        int quantity
        decimal line_amount
        boolean is_revenue
    }
    dim_customer {
        bigint customer_id PK
        string full_name
        string country
    }
    dim_product {
        bigint product_id PK
        string sku
        string category
    }
    dim_date {
        int date_key PK
        date date
        int year
        string month_name
        boolean is_weekend
    }
```

- **Fact table:** events/measurements, many rows, mostly numbers and keys.
- **Dimensions:** the "by" in "revenue *by* category". Fewer rows, descriptive.
- **Grain:** the single most important modeling decision: *what does one row
  represent?* Here: **one order line item**. Write it down; every column must be
  true at that grain.

### Marts

`mart_daily_sales` is a pre-aggregated table (day × category × country) shaped for one
dashboard. Dashboards querying a small mart are fast and cheap. The star schema stays
available for ad-hoc questions.

### Full rebuild vs incremental

| Table | Strategy | Why |
|---|---|---|
| Dimensions | Rebuild each run (`createOrReplace`) | Small; simplest correct approach |
| `dim_date` | Rebuild | Generated, tiny |
| `fct_order_items` | **Incremental MERGE** of orders changed since last run | Facts grow forever; rebuilding gets slower every day |
| `mart_daily_sales` | Rebuild from the fact | Small aggregate |

Rule of thumb: start with full rebuilds (they're always correct); switch a table to
incremental when it gets slow.

### Revenue logic lives in one place

`is_revenue = status in (paid, shipped, delivered)` is computed once, in the fact.
Every dashboard and analyst uses that flag instead of re-implementing the rule. One
definition, consistent numbers everywhere.

## Steps

### 1. Models as pure functions

**`src/lakehouse/model/star.py`**

```python
"""Gold star schema: pure functions that build dimensions, facts and marts."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

REVENUE_STATUSES = ["paid", "shipped", "delivered"]


def dim_customer(customers: DataFrame) -> DataFrame:
    return customers.select(
        "customer_id",
        "full_name",
        "email",
        "email_valid",
        "country",
        F.col("created_at").alias("customer_since"),
        "updated_at",
    )


def dim_product(products: DataFrame) -> DataFrame:
    return products.select("product_id", "sku", "name", "category", "unit_price", "updated_at")


def dim_date(spark: SparkSession, start: str, end: str) -> DataFrame:
    """One row per calendar day between start and end (inclusive), 'YYYY-MM-DD'."""
    days = spark.sql(
        f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS date"
    )
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day_of_month"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def fct_order_items(orders: DataFrame, items: DataFrame) -> DataFrame:
    """Grain: one row per order line item.

    Inner join: items whose order is missing from silver (e.g. the order
    was quarantined) are excluded; the relationship check in silver warns
    about them.
    """
    o = orders.select(
        "order_id", "customer_id", "status", "order_ts",
        F.col("updated_at").alias("order_updated_at"),
    )
    i = items.select(
        "order_item_id", "order_id", "product_id", "quantity", "unit_price",
        F.col("updated_at").alias("item_updated_at"),
    )
    return (
        i.join(o, "order_id", "inner")
        .select(
            "order_item_id",
            "order_id",
            "customer_id",
            "product_id",
            F.date_format("order_ts", "yyyyMMdd").cast("int").alias("date_key"),
            "order_ts",
            "status",
            "quantity",
            "unit_price",
            (F.col("quantity") * F.col("unit_price")).cast("decimal(12,2)").alias("line_amount"),
            F.col("status").isin(REVENUE_STATUSES).alias("is_revenue"),
            F.greatest("order_updated_at", "item_updated_at").alias("updated_at"),
        )
    )


def mart_daily_sales(fct: DataFrame, customers: DataFrame, products: DataFrame) -> DataFrame:
    """Dashboard-ready aggregate: one row per day x category x country."""
    revenue_lines = fct.where("is_revenue")
    return (
        revenue_lines
        .join(products.select("product_id", "category"), "product_id", "left")
        .join(customers.select("customer_id", "country"), "customer_id", "left")
        .withColumn("order_date", F.to_date("order_ts"))
        .fillna({"category": "unknown", "country": "ZZ"})
        .groupBy("order_date", "category", "country")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("line_amount").cast("decimal(14,2)").alias("revenue"),
        )
        .withColumn("avg_order_value", (F.col("revenue") / F.col("orders")).cast("decimal(12,2)"))
    )
```

### 2. Tests

**`tests/test_star.py`**

```python
from datetime import datetime
from decimal import Decimal

from lakehouse.model import star

T = datetime(2026, 3, 14, 9, 30)


def test_fact_and_mart(spark):
    orders = spark.createDataFrame(
        [(1, 100, "paid", T, T), (2, 100, "cancelled", T, T)],
        "order_id long, customer_id long, status string, order_ts timestamp, updated_at timestamp",
    )
    items = spark.createDataFrame(
        [(10, 1, 7, 2, Decimal("5.00"), T), (11, 1, 8, 1, Decimal("20.00"), T),
         (12, 2, 7, 1, Decimal("5.00"), T)],
        "order_item_id long, order_id long, product_id long, quantity int, "
        "unit_price decimal(10,2), updated_at timestamp",
    )
    fct = star.fct_order_items(orders, items)
    assert fct.count() == 3
    assert {r.order_item_id: r.line_amount for r in fct.collect()}[10] == Decimal("10.00")

    customers = spark.createDataFrame([(100, "US")], "customer_id long, country string")
    products = spark.createDataFrame([(7, "toys"), (8, "books")], "product_id long, category string")
    mart = {(r.category, r.country): r for r in star.mart_daily_sales(fct, customers, products).collect()}

    # cancelled order 2 is excluded from revenue
    assert mart[("toys", "US")].revenue == Decimal("10.00")
    assert mart[("books", "US")].orders == 1


def test_dim_date(spark):
    d = star.dim_date(spark, "2026-01-01", "2026-01-07").collect()
    assert len(d) == 7
    assert d[0].date_key == 20260101 and d[0].day_name == "Thursday"
    assert sum(r.is_weekend for r in d) == 2
```

```bash
$ pytest -q tests/test_star.py
```

### 3. The gold job

**`src/lakehouse/jobs/build_gold.py`**

```python
"""Gold: build the star schema and the dashboard mart from silver.

  dim_customer, dim_product, dim_date  -> fully rebuilt each run (small)
  fct_order_items                      -> incremental MERGE of changed orders
  mart_daily_sales                     -> rebuilt from the fact (small aggregate)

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
    customers = spark.table("silver.customers")
    products = spark.table("silver.products")
    tables.replace(star.dim_customer(customers), "gold.dim_customer")
    tables.replace(star.dim_product(products), "gold.dim_product")

    bounds = spark.table("silver.orders").agg(
        F.date_format(F.min("order_ts"), "yyyy-MM-dd").alias("lo"),
        F.date_format(F.date_add(F.max("order_ts"), 365), "yyyy-MM-dd").alias("hi"),
    ).first()
    if bounds["lo"]:
        tables.replace(star.dim_date(spark, bounds["lo"], bounds["hi"]), "gold.dim_date")


def build_fact(spark: SparkSession) -> None:
    """Rebuild fact rows only for orders touched since the last gold run."""
    low = watermarks.get_watermark(spark, PIPELINE, "fct_order_items")
    since = F.col("_silver_loaded_at") > F.lit(low).cast("timestamp")
    orders = spark.table("silver.orders")
    items = spark.table("silver.order_items")

    changed_ids = (
        orders.where(since).select("order_id")
        .union(items.where(since).select("order_id"))
        .distinct()
    )
    high = max(
        filter(None, [tables.max_as_string(orders, "_silver_loaded_at"),
                      tables.max_as_string(items, "_silver_loaded_at")]),
        default=None,
    )
    if high is None or changed_ids.isEmpty():
        print("[gold] fct_order_items: no changed orders")
        return

    fact = star.fct_order_items(
        orders.join(changed_ids, "order_id", "left_semi"),
        items.join(changed_ids, "order_id", "left_semi"),
    )
    tables.merge_upsert(fact, "gold.fct_order_items", ["order_item_id"],
                        partition_by=[partitioning.months("order_ts")])
    watermarks.set_watermark(spark, PIPELINE, "fct_order_items", high)
    print(f"[gold] fct_order_items: merged changes up to {high}")


def build_mart(spark: SparkSession) -> None:
    mart = star.mart_daily_sales(
        spark.table("gold.fct_order_items"),
        spark.table("gold.dim_customer"),
        spark.table("gold.dim_product"),
    )
    tables.replace(mart, "gold.mart_daily_sales")


def check_gold(spark: SparkSession) -> None:
    fct = spark.table("gold.fct_order_items")
    c.run_checks(spark, "gold.fct_order_items", fct, [
        c.unique("order_item_id"),
        c.not_null("date_key"),
        c.expression("line_amount_non_negative", "line_amount >= 0"),
        c.relationship("customer_id", spark.table("gold.dim_customer"), "customer_id"),
        c.relationship("product_id", spark.table("gold.dim_product"), "product_id"),
        c.relationship("date_key", spark.table("gold.dim_date"), "date_key", severity="error"),
    ])
    c.run_checks(spark, "gold.mart_daily_sales", spark.table("gold.mart_daily_sales"), [
        c.min_rows(1),
        c.unique("order_date", "category", "country"),
        c.fresh_within("order_date", 60 * 24 * 2),
    ])


def main() -> None:
    spark = get_spark("build_gold")
    watermarks.ensure_table(spark)
    if not tables.table_exists(spark, "silver.order_items"):
        print("[gold] silver not built yet, skipping")
        return
    build_dimensions(spark)
    build_fact(spark)
    build_mart(spark)
    check_gold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
```

How the incremental fact works:

1. Find `order_id`s where the order **or** any of its items changed in silver since
   the gold watermark (`_silver_loaded_at`).
2. Rebuild fact rows for just those orders (`left_semi` join = "keep rows whose key
   is in that set").
3. MERGE on `order_item_id`. An order that went `paid → shipped` updates its existing
   fact rows.

The fact is partitioned by `months(order_ts)`, so queries filtered by date only read
the relevant months.

### 4. Run the whole chain

```bash
$ python -m lakehouse.jobs.build_gold
```

### 5. Ask business questions

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")

spark.sql("""
  SELECT order_date, sum(revenue) AS revenue, sum(orders) AS orders
  FROM gold.mart_daily_sales GROUP BY 1 ORDER BY 1
""").show()

spark.sql("""
  SELECT p.category, round(sum(f.line_amount), 2) AS revenue
  FROM gold.fct_order_items f JOIN gold.dim_product p USING (product_id)
  WHERE f.is_revenue
  GROUP BY 1 ORDER BY 2 DESC
""").show()

spark.sql("""
  SELECT d.day_name, count(DISTINCT f.order_id) AS orders
  FROM gold.fct_order_items f JOIN gold.dim_date d USING (date_key)
  GROUP BY 1
""").show()
```

### 6. A full cycle by hand

You now have the whole pipeline. Run one complete cycle:

```bash
$ python -m lakehouse.source.generator --ticks 5
$ sleep 60
$ python -m lakehouse.jobs.ingest_bronze
$ python -m lakehouse.jobs.build_silver
$ python -m lakehouse.jobs.build_gold
```

Re-run the revenue query: the numbers moved.

## Checkpoint

- `gold.dim_customer`, `dim_product`, `dim_date`, `fct_order_items`,
  `mart_daily_sales` exist.
- `count(*) == count(DISTINCT order_item_id)` on the fact.
- Gold DQ checks pass (orphan warnings are fine).

## Exercises

1. **Reconcile.** Compute total revenue from `silver.orders` + `silver.order_items`
   directly and compare it to `sum(revenue)` in the mart. They must match. This
   "reconciliation test" is one of the most valuable checks in real pipelines.
2. **SCD Type 2.** `dim_customer` is *Type 1*: if a customer moves country, history
   is rewritten. Make a `dim_customer_history` with `valid_from`, `valid_to`,
   `is_current`, built from **bronze** (which has every version). Hint: `lead()` over
   `updated_at` per customer gives each version's `valid_to`.
3. Add a `mart_customer_ltv`: lifetime revenue, first/last order date and order count
   per customer.

```bash
$ git add -A && git commit -m "Gold layer"
```

Next: [09 · Serving with Trino →](09-serving-trino.md)
