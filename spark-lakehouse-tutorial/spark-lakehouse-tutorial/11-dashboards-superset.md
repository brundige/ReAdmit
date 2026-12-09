# 11 · Dashboards with Superset

> **Goal:** connect Superset to Trino and build a sales dashboard and a data-quality
> dashboard that refresh themselves as the pipeline runs.

## Concepts

**Apache Superset** is an open-source BI tool. Three building blocks:

- **Database connection:** how Superset reaches Trino (a SQLAlchemy URI).
- **Dataset:** a table (or saved SQL query) you build charts from. You can add
  calculated columns and metrics here, so the logic is defined once.
- **Chart → Dashboard:** visualisations, arranged on a page with filters.

Superset only *queries*; it never copies data. When the pipeline updates
`gold.mart_daily_sales`, the next dashboard refresh shows it.

## Steps

### 1. The Superset image

The official image doesn't include a Trino driver. We add it:

**`infra/superset/Dockerfile`**

```dockerfile
FROM apache/superset:6.0.0

# Superset needs the Trino SQLAlchemy driver. It must go into Superset's own
# virtualenv (/app/.venv), not the system Python.
USER root
RUN (command -v uv >/dev/null || pip install --no-cache-dir uv) \
    && uv pip install --python /app/.venv/bin/python --no-cache trino
USER superset
```

### 2. Add the service

```yaml
  superset:
    build: ./infra/superset
    depends_on:
      - trino
    environment:
      SUPERSET_SECRET_KEY: ${SUPERSET_SECRET_KEY}
    ports:
      - "8088:8088"
    volumes:
      - superset-home:/app/superset_home
    command:
      - /bin/sh
      - -c
      - |
        superset db upgrade &&
        (superset fab create-admin --username admin --firstname Admin --lastname User \
           --email admin@example.com --password admin || true) &&
        superset init &&
        superset run -h 0.0.0.0 -p 8088 --with-threads
```

Add `superset-home:` to the top-level `volumes:`.

The start-up command creates Superset's own metadata database (SQLite in the
volume), an `admin`/`admin` user, default roles, and then starts the web server.
`superset run` is the development server, fine for one user on a laptop.

Change `SUPERSET_SECRET_KEY` in `.env` to a long random string first:

```bash
$ python -c "import secrets; print(secrets.token_urlsafe(48))"
```

```bash
$ docker compose up -d --build superset
$ docker compose logs -f superset   # wait for "Running on http://0.0.0.0:8088"
```

Open http://localhost:8088 and log in as `admin` / `admin`.

### 3. Connect to Trino

**Settings (top right) → Database Connections → + Database** → choose **Trino** (if
it's not listed, the driver didn't install; see Appendix A) → enter the SQLAlchemy
URI:

```text
trino://superset@trino:8080/lakehouse
```

`trino` is the Docker service name and `8080` the port *inside* the network (not
8081). The user name is arbitrary; we haven't enabled Trino authentication.

**Test Connection → Connect.**

Try **SQL → SQL Lab**: pick the database, schema `gold`, and run

```sql
SELECT * FROM mart_daily_sales ORDER BY order_date DESC LIMIT 50
```

### 4. Create datasets

**Datasets → + Dataset**: database *Trino*, schema `gold`, table `mart_daily_sales`
→ **Create dataset and create chart**.

Then edit the dataset (**Datasets → ✎ on mart_daily_sales → Metrics**) and add
reusable metrics:

| Metric name | SQL expression |
|---|---|
| `total_revenue` | `SUM(revenue)` |
| `total_orders` | `SUM(orders)` |
| `aov` | `SUM(revenue) / NULLIF(SUM(orders), 0)` |

> Why not `AVG(avg_order_value)`? Averaging pre-computed averages weights every
> row equally regardless of size: a classic BI mistake. Re-derive ratios from sums.

Repeat for `ops.dq_results` (schema `ops`).

### 5. Build charts

Menus move a little between Superset versions, but the flow is: **Charts → + Chart →
pick dataset → pick type → configure → Save (add to a new dashboard "Shop sales")**.

| Chart | Type | Configuration |
|---|---|---|
| Revenue (last 7 days) | **Big Number with Trendline** | Metric `total_revenue`, time column `order_date`, time grain *Day* |
| Revenue by day | **Line Chart** | X-axis `order_date` (grain *Day*), metric `total_revenue`, dimension `category` |
| Revenue by category | **Bar Chart** | X-axis `category`, metric `total_revenue`, sort descending |
| Orders by country | **Pie Chart** or **World Map** | Dimension `country`, metric `total_orders` |
| Average order value | **Big Number** | Metric `aov` |

For the **data-quality dashboard** ("Pipeline health"), from `ops.dq_results`:

| Chart | Type | Configuration |
|---|---|---|
| Failed checks over time | **Bar Chart** | X-axis `checked_at` (grain *Hour*), metric `COUNT(*)`, filter `passed = false`, dimension `severity` |
| Latest results | **Table** | Columns `checked_at, table_name, check_name, severity, passed, failed_rows`, sort `checked_at` desc, row limit 100 |

### 6. Assemble the dashboard

Open **Dashboards → Shop sales → Edit dashboard**: drag charts into a layout, add a
**native filter** (Filters panel → + → *Value* filter on `category`, and a *Time range*
filter on `order_date`), then **Save**.

Make it live: **⋯ (dashboard menu) → Set auto-refresh interval → 10 minutes**. With
the pipeline running every 30 minutes and the simulator every 5, watch the numbers
change over the next hour.

## Checkpoint

- The *Shop sales* dashboard shows revenue by day and category, and moves over time.
- The *Pipeline health* dashboard shows check results, including the orphan warnings
  from chapter 07.
- Filtering by category updates every chart.

## Exercises

1. Build a chart from the star schema instead of the mart: create a *virtual
   dataset* in SQL Lab joining `fct_order_items` to `dim_product` and `dim_date`
   ("Save → Save dataset"), then chart revenue by `day_name`.
2. Add a **freshness tile**: Big Number of
   `date_diff('minute', max(_silver_loaded_at), current_timestamp)` on
   `silver.orders`. It's the single most useful number on a pipeline dashboard.

```bash
$ git add -A && git commit -m "Superset dashboards"
```

Next: [12 · Operations →](12-operations.md)
