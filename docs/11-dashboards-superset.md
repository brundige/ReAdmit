# 11 · Dashboards with Superset

> **Goal:** connect Superset to Trino and build a readmissions dashboard (our rates
> vs CMS) and a pipeline-health dashboard that refresh themselves as the pipeline
> runs.

## Concepts

**Apache Superset** is an open-source BI tool. Three building blocks:

- **Database connection:** how Superset reaches Trino (a SQLAlchemy URI).
- **Dataset:** a table (or saved SQL query) you build charts from. You can add
  calculated columns and metrics here, so the logic is defined once.
- **Chart → Dashboard:** visualisations, arranged on a page with filters.

Superset only *queries*; it never copies data. When the pipeline updates
`gold.mart_readmissions`, the next dashboard refresh shows it.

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
SELECT * FROM mart_readmissions ORDER BY discharge_month DESC LIMIT 50
```

### 4. Create datasets

**Datasets → + Dataset**: database *Trino*, schema `gold`, table `mart_readmissions`
→ **Create dataset and create chart**.

Then edit the dataset (**Datasets → ✎ on mart_readmissions → Metrics**) and add
reusable metrics:

| Metric name | SQL expression |
|---|---|
| `index_stays` | `SUM(index_stays)` |
| `readmissions` | `SUM(readmissions_30d)` |
| `readmission_rate` | `100.0 * SUM(readmissions_30d) / NULLIF(SUM(index_stays), 0)` |
| `cms_predicted_rate` | `SUM(cms_predicted_rate * index_stays) / NULLIF(SUM(CASE WHEN cms_predicted_rate IS NOT NULL THEN index_stays END), 0)` |

> Why not `AVG(observed_rate)`? Averaging pre-computed rates gives a hospital with 3
> stays the same weight as one with 300: a classic BI mistake. Always re-derive
> ratios from sums. Likewise the CMS benchmark is weighted by our volume, so it's
> compared like-for-like with our rate.

Repeat for `ops.dq_results` (schema `ops`).

### 5. Build charts

Menus move a little between Superset versions, but the flow is: **Charts → + Chart →
pick dataset → pick type → configure → Save (add to a new dashboard "Readmissions")**.

| Chart | Type | Configuration |
|---|---|---|
| 30-day readmission rate | **Big Number with Trendline** | Metric `readmission_rate`, time column `discharge_month`, grain *Month* |
| Index stays | **Big Number** | Metric `index_stays` |
| Rate by month and condition | **Line Chart** | X-axis `discharge_month` (grain *Month*), metric `readmission_rate`, dimension `condition` |
| Ours vs CMS by condition | **Bar Chart** | X-axis `condition`, metrics `readmission_rate` **and** `cms_predicted_rate` (two bars per condition) |
| Ours vs CMS per hospital | **Bubble Chart** | Entity `facility_name`, series `condition`, X `cms_predicted_rate`, Y `readmission_rate`, size `index_stays` |
| Hospital league table | **Table** | Group by `facility_name, state, overall_rating, condition`; metrics `index_stays, readmission_rate, cms_predicted_rate`, plus `MAX(cms_excess_readmission_ratio)` labelled *CMS ERR*; sort by `readmission_rate` desc |

The bubble chart is the known-answer test made visual: bubbles should scatter around
the diagonal (our rate ≈ CMS predicted), with small hospitals (small bubbles) spread
widest because few stays make rates noisy.

For the **pipeline-health dashboard** ("Pipeline health"), from `ops.dq_results`:

| Chart | Type | Configuration |
|---|---|---|
| Failed checks over time | **Bar Chart** | X-axis `checked_at` (grain *Hour*), metric `COUNT(*)`, filter `passed = false`, dimension `severity` |
| Latest results | **Table** | Columns `checked_at, table_name, check_name, severity, passed, failed_rows`, sort `checked_at` desc, row limit 100 |

### 6. Assemble the dashboard

Open **Dashboards → Readmissions → Edit dashboard**: drag charts into a layout, add
**native filters** (Filters panel → + → *Value* filters on `condition`, `state` and
`facility_name`, and a *Time range* filter on `discharge_month`), then **Save**.

Make it live: **⋯ (dashboard menu) → Set auto-refresh interval → 10 minutes**. With
the pipeline running every 30 minutes and the simulator every 5, new discharge months
fill in as simulated time passes.

## Checkpoint

- The *Readmissions* dashboard shows rates by month and condition, and ours vs CMS.
- In the bar chart, HIP_KNEE has the lowest rate on both sides, and the ranking of
  conditions matches CMS.
- The *Pipeline health* dashboard shows check results, including the orphan
  warnings from chapter 07.
- Filtering by state updates every chart.

## Exercises

1. Build a chart from the star schema instead of the mart: in SQL Lab, join
   `fct_encounters` to `dim_hospital` and `dim_condition`, compute the distribution of
   `days_to_readmission`, "Save → Save dataset", and chart it as a histogram. Do
   readmissions cluster early in the 30-day window?
2. Add a **freshness tile**: Big Number of
   `date_diff('minute', max(_silver_loaded_at), current_timestamp)` on
   `silver.encounters`. It's the single most useful number on a pipeline dashboard.
3. Add a **"CMS data version"** text tile showing `max(cms_version)` from
   `silver.hospitals`, so viewers know which CMS release the benchmarks come from.

```bash
$ git add -A && git commit -m "Superset dashboards"
```

Next: [12 · Operations →](12-operations.md)
