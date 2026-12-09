# 04 · The source system

> **Goal:** run a Postgres "shop" database and a generator that keeps writing
> realistic, slightly messy data into it, so your pipeline has something real to
> ingest.

## Concepts

The source is an **OLTP** (online transaction processing) database: normalised
tables, one row per entity, rows updated in place. When an order ships, its
`status` changes from `paid` to `shipped` and the old value is gone. That's why
we'll capture history ourselves in bronze.

There are two common ways to pull changes out of a database:

| Approach | How | Pros | Cons |
|---|---|---|---|
| **Query-based (watermark)** | `SELECT … WHERE updated_at > last_seen` on a schedule | Simple, works anywhere | Needs a reliable `updated_at`; misses hard deletes; intermediate changes between runs are lost |
| **Log-based CDC** | Read the database's transaction log (Debezium) | Every change incl. deletes, low source load | More moving parts (Kafka, connectors) |

We'll start with watermarks (chapter 05) and upgrade to CDC in chapter 14.

Watermarks only work if `updated_at` is **always** maintained. Application code
forgets; database triggers don't. So the schema uses a trigger.

## Steps

### 1. Schema

**`infra/source-db/01_schema.sql`**

```sql
-- Source system: a small online shop (the "OLTP" database we ingest from).
-- Runs automatically the first time the source-db container starts.

CREATE TABLE customers (
    customer_id  BIGSERIAL PRIMARY KEY,
    email        TEXT,
    full_name    TEXT,
    country      TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE products (
    product_id   BIGSERIAL PRIMARY KEY,
    sku          TEXT,
    name         TEXT,
    category     TEXT,
    unit_price   NUMERIC(10, 2),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    order_id     BIGSERIAL PRIMARY KEY,
    customer_id  BIGINT,             -- deliberately no FK: real sources are messy
    status       TEXT,
    order_ts     TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
    order_item_id BIGSERIAL PRIMARY KEY,
    order_id      BIGINT,
    product_id    BIGINT,
    quantity      INTEGER,
    unit_price    NUMERIC(10, 2),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Keep updated_at honest: any UPDATE bumps it automatically.
-- Incremental ingestion (chapter 05) depends on this column.
CREATE OR REPLACE FUNCTION touch_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER customers_touch   BEFORE UPDATE ON customers   FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER products_touch    BEFORE UPDATE ON products    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER orders_touch      BEFORE UPDATE ON orders      FOR EACH ROW EXECUTE FUNCTION touch_updated_at();
CREATE TRIGGER order_items_touch BEFORE UPDATE ON order_items FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

-- Indexes so "WHERE updated_at > ?" stays fast as tables grow
CREATE INDEX ON customers   (updated_at);
CREATE INDEX ON products    (updated_at);
CREATE INDEX ON orders      (updated_at);
CREATE INDEX ON order_items (updated_at);
```

Notice what's *missing*: no foreign keys, no `NOT NULL` on many columns, `status` as
free text. Real source systems are like this, often for legacy reasons, and the
pipeline has to cope.

### 2. Add the service

Add to `services:` in `docker-compose.yml`:

```yaml
  # ---------------------------------------------------------- source system
  source-db:
    image: postgres:17
    environment:
      POSTGRES_DB: shop
      POSTGRES_USER: ${SOURCE_USER}
      POSTGRES_PASSWORD: ${SOURCE_PASSWORD}
    ports:
      - "5433:5432"
    volumes:
      - source-db-data:/var/lib/postgresql/data
      - ./infra/source-db:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${SOURCE_USER} -d shop"]
      interval: 5s
      retries: 10
```

and add `source-db-data:` under the top-level `volumes:`.

- Port **5433** on your machine (not 5432) avoids clashing with any Postgres you
  already run.
- Files in `/docker-entrypoint-initdb.d` run **only when the data volume is empty**,
  i.e. on first start. If you change the schema later, reset with
  `docker compose rm -sf source-db && docker volume rm lakehouse_source-db-data`.

```bash
$ docker compose up -d source-db
$ docker compose exec source-db psql -U shop -d shop -c '\dt'
```

### 3. The generator

**`src/lakehouse/source/generator.py`**

```python
"""Simulates activity in the shop's source database.

Each "tick" it:
  * signs up a few customers
  * places new orders (1-4 line items each)
  * moves existing orders through pending -> paid -> shipped -> delivered
    (and sometimes cancels one)
  * occasionally changes a product price

About 5% of writes are deliberately dirty (bad emails, messy country
names, odd status casing, negative quantities, missing customer ids) so the
silver layer has real cleaning work to do.

Usage:
    python -m lakehouse.source.generator              # one tick
    python -m lakehouse.source.generator --ticks 20   # 20 ticks
    python -m lakehouse.source.generator --loop 10    # forever, every 10 s
"""
import argparse
import random
import time

import psycopg

from lakehouse.config import settings

DIRTY_RATE = 0.05

FIRST = ["Ana", "Ben", "Chen", "Dara", "Eli", "Fatima", "Gus", "Hana", "Ivan", "Jo",
         "Kai", "Lena", "Marco", "Nia", "Omar", "Priya", "Quinn", "Rosa", "Sam", "Tara"]
LAST = ["Smith", "Garcia", "Kim", "Okafor", "Novak", "Rossi", "Silva", "Tanaka",
        "Muller", "Dubois", "Patel", "Jones", "Lee", "Brown", "Haddad"]
# Clean ISO codes plus the messy variants a real form produces
COUNTRIES_CLEAN = ["US", "GB", "DE", "CA", "FR"]
COUNTRIES_DIRTY = ["usa", "United States", " us ", "U.K.", "united kingdom",
                   "Germany", "canada", "France", "XX", ""]
CATEGORIES = ["electronics", "books", "home", "toys", "sports"]
PRODUCTS = {
    "electronics": ["Headphones", "Keyboard", "Mouse", "Monitor", "Webcam", "Charger"],
    "books": ["Novel", "Cookbook", "Atlas", "Biography", "Comic"],
    "home": ["Lamp", "Mug", "Blanket", "Vase", "Pillow", "Kettle"],
    "toys": ["Puzzle", "Robot", "Kite", "Blocks", "Board Game"],
    "sports": ["Ball", "Racket", "Yoga Mat", "Bottle", "Helmet"],
}
STATUS_FLOW = {"pending": "paid", "paid": "shipped", "shipped": "delivered"}


def dirty() -> bool:
    return random.random() < DIRTY_RATE


def seed_products(cur) -> None:
    cur.execute("SELECT count(*) FROM products")
    if cur.fetchone()[0] > 0:
        return
    rows = []
    for category, names in PRODUCTS.items():
        for i, name in enumerate(names):
            sku = f"{category[:3].upper()}-{i:03d}"
            category_value = category.upper() if dirty() else category  # messy casing
            rows.append((sku, name, category_value, round(random.uniform(5, 300), 2)))
    cur.executemany(
        "INSERT INTO products (sku, name, category, unit_price) VALUES (%s, %s, %s, %s)", rows)


def new_customers(cur, n: int) -> None:
    for _ in range(n):
        first, last = random.choice(FIRST), random.choice(LAST)
        email = f"{first}.{last}{random.randint(1, 9999)}@example.com"
        if dirty():
            email = random.choice([f"  {email.upper()} ", email.replace("@", "_at_"), None])
        country = random.choice(COUNTRIES_DIRTY) if dirty() else random.choice(COUNTRIES_CLEAN)
        cur.execute(
            "INSERT INTO customers (email, full_name, country) VALUES (%s, %s, %s)",
            (email, f"{first} {last}", country),
        )


def new_orders(cur, n: int) -> None:
    cur.execute("SELECT customer_id FROM customers ORDER BY random() LIMIT %s", (n,))
    customer_ids = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT product_id, unit_price FROM products")
    products = cur.fetchall()
    if not customer_ids or not products:
        return
    for customer_id in customer_ids:
        status = random.choice([" Pending", "PENDING"]) if dirty() else "pending"
        cust = None if dirty() else customer_id
        cur.execute(
            "INSERT INTO orders (customer_id, status, order_ts) VALUES (%s, %s, now()) "
            "RETURNING order_id",
            (cust, status),
        )
        order_id = cur.fetchone()[0]
        for product_id, price in random.sample(products, k=random.randint(1, 4)):
            qty = random.randint(1, 3)
            if dirty():
                qty = random.choice([0, -1])
            cur.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
                "VALUES (%s, %s, %s, %s)",
                (order_id, product_id, qty, price),
            )


def progress_orders(cur, n: int) -> None:
    cur.execute(
        "SELECT order_id, lower(trim(status)) FROM orders "
        "WHERE lower(trim(status)) IN ('pending', 'paid', 'shipped') "
        "ORDER BY random() LIMIT %s",
        (n,),
    )
    for order_id, status in cur.fetchall():
        next_status = "cancelled" if (status == "pending" and random.random() < 0.1) \
            else STATUS_FLOW[status]
        cur.execute("UPDATE orders SET status = %s WHERE order_id = %s", (next_status, order_id))


def reprice_product(cur) -> None:
    if random.random() < 0.2:
        cur.execute(
            "UPDATE products SET unit_price = round((unit_price * %s)::numeric, 2) "
            "WHERE product_id = (SELECT product_id FROM products ORDER BY random() LIMIT 1)",
            (random.uniform(0.9, 1.1),),
        )


def tick(conn) -> None:
    with conn.cursor() as cur:
        seed_products(cur)
        new_customers(cur, random.randint(1, 5))
        new_orders(cur, random.randint(3, 15))
        progress_orders(cur, random.randint(5, 20))
        reprice_product(cur)
    conn.commit()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ticks", type=int, default=1)
    parser.add_argument("--loop", type=float, default=None,
                        help="run forever, sleeping this many seconds between ticks")
    args = parser.parse_args()

    with psycopg.connect(settings.source_dsn) as conn:
        if args.loop:
            while True:
                tick(conn)
                print("tick", flush=True)
                time.sleep(args.loop)
        for _ in range(args.ticks):
            tick(conn)
        print(f"done: {args.ticks} tick(s)")


if __name__ == "__main__":
    main()
```

Things to notice:

- It writes **changes**, not just inserts: orders move through statuses, prices
  change. This is what makes incremental ingestion interesting.
- `DIRTY_RATE` injects realistic problems: `" Pending"` with odd casing, emails
  that aren't emails, `"United States"` vs `"usa"` vs `"US"`, zero/negative
  quantities, orders without a customer.
- One `commit()` per tick, so each tick is atomic.

Run 20 ticks (PyCharm run config: module `lakehouse.source.generator`, parameters
`--ticks 20`):

```bash
$ python -m lakehouse.source.generator --ticks 20
```

### 4. Look at the data

```bash
$ docker compose exec source-db psql -U shop -d shop
```

```sql
SELECT count(*) FROM customers;
SELECT count(*) FROM orders;

-- the mess you'll clean in silver
SELECT country, count(*) FROM customers GROUP BY 1 ORDER BY 2 DESC;
SELECT status, count(*) FROM orders GROUP BY 1 ORDER BY 2 DESC;
SELECT * FROM order_items WHERE quantity <= 0;
SELECT * FROM orders WHERE customer_id IS NULL;

-- the trigger in action: updated_at > created_at once an order has progressed
SELECT order_id, status, created_at, updated_at
FROM orders WHERE updated_at > created_at LIMIT 5;
\q
```

> **PyCharm Professional:** the **Database** tool window can connect to
> `localhost:5433` (user/password `shop`) and browse tables with a GUI.

## Checkpoint

- Four tables with rows in them.
- You can find at least one of each kind of dirty data (you may need more ticks;
  only ~5% of writes are dirty).

## Exercise

Change `DIRTY_RATE` to `0.3`, run 5 ticks and watch how the mess grows. Put it back
to `0.05` afterwards.

```bash
$ git add -A && git commit -m "Source system"
```

Next: [05 · Bronze: ingestion →](05-ingestion-bronze.md)
