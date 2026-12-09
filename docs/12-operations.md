# 12 · Operations: keeping it healthy

> **Goal:** learn the day-2 skills: table maintenance, recovering from bad data,
> replaying from bronze, handling schema changes, and knowing when something is
> wrong.

## 1. Table maintenance

Every pipeline run commits new snapshots and writes new, small files. After a week
of 30-minute runs, each table has hundreds of snapshots and many small Parquet files.
Queries slow down (more files to open) and storage grows (old snapshots pin old
files).

The `lakehouse_maintenance` DAG from chapter 10 runs `jobs/maintenance.py` nightly.
For each table it calls four Iceberg procedures:

| Procedure | What it does |
|---|---|
| `rewrite_data_files` | Compacts many small files into fewer large ones (target ~512 MB by default) |
| `rewrite_manifests` | Compacts the metadata files that list the data files |
| `expire_snapshots` | Drops snapshots older than 7 days (keeping at least 10) and deletes files only they referenced. **Time travel beyond 7 days is gone after this.** |
| `remove_orphan_files` | Deletes files no snapshot references, e.g. left behind by a crashed write. Only files older than 3 days, so it never touches a write in progress. |

Run it now and compare before and after:

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")
def stats(t):
    spark.sql(f"""SELECT '{t}' AS t,
                         (SELECT count(*) FROM {t}.snapshots) AS snapshots,
                         (SELECT count(*) FROM {t}.files)     AS files""").show()
stats("bronze.encounters"); stats("silver.encounters")
```

```bash
$ docker compose exec airflow python -m lakehouse.jobs.maintenance
```

Run `stats(...)` again. (Spark caches table metadata per session, so if the numbers
don't change, call `spark.catalog.clearCache()` or start a new session.)

## 2. Recovering from bad data: rollback

Scenario: a bug in a cleaning rule wrote garbage into `silver.encounters` an hour ago.

```python
spark.sql("""
  SELECT snapshot_id, committed_at, summary['added-records'] AS added
  FROM silver.encounters.snapshots ORDER BY committed_at DESC
""").show(truncate=False)

# Make the table current again as of a known-good snapshot
spark.sql("CALL lakehouse.system.rollback_to_snapshot('silver.encounters', <good_snapshot_id>)")
```

Rollback is instant: it only moves the table's pointer. But think about the
**watermark**: silver's watermark still says "processed up to now", so the bronze rows
from the bad runs would never be re-processed. After a rollback, also move the
watermark back (or follow the replay recipe below).

## 3. Replaying from bronze

This is why bronze is append-only. To rebuild silver and gold after fixing a bug:

1. **Pause** `lakehouse_pipeline` in Airflow.
2. Reset the downstream watermarks:

   ```python
   spark.sql("DELETE FROM ops.watermarks WHERE pipeline IN ('silver', 'gold')")
   ```

3. Choose:
   - **Re-merge** (keeps tables): just run the jobs. Every key gets re-processed
     through the *fixed* logic. The MERGE guard is `>=`, so a row with the *same*
     `updated_at` is overwritten, which is exactly what makes replays with fixed
     logic work.
   - **Full rebuild**: `DROP TABLE silver.encounters PURGE` (etc.) first, for when
     the table's *shape* changed.

   CMS silver tables are rebuilt from the newest bronze snapshot whenever their
   watermark is reset, so the `DELETE` above covers them too.
4. Run:

   ```bash
   $ docker compose exec airflow python -m lakehouse.jobs.build_silver
   $ docker compose exec airflow python -m lakehouse.jobs.build_gold
   ```

5. Unpause the DAG.

## 4. Schema changes in the source

Both sources will change shape eventually. CMS in particular adds, renames and
reorders columns between releases.

**Scenario A: the EHR adds a column.**

```bash
$ docker compose exec source-db psql -U ehr -d ehr \
    -c "ALTER TABLE patients ADD COLUMN preferred_language TEXT DEFAULT 'en'"
```

The next `ingest_bronze` fails with an error about too many data columns: bronze's
schema doesn't have the column.

**Scenario B: CMS adds a column** to the hospitals file in its next release. Same
error, this time in `ingest_cms`.

Decide **deliberately** how each layer should react:

- **Bronze** should accept new columns automatically. It's raw, and you never want
  ingestion to stop over an additive change. Allow it per table, and add
  `mergeSchema` to the append in `ops/tables.py`:

  ```python
  for t in ["bronze.patients", "bronze.encounters", "bronze.cms_hospitals", "bronze.cms_hrrp"]:
      spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('write.spark.accept-any-schema'='true')")
  ```

  ```python
  # in tables.append(), the existing-table branch:
  df.writeTo(name).option("mergeSchema", "true").append()
  ```

- **Silver and gold** are contracts with downstream users. They select explicit
  columns (look at `clean_hospitals`), so a new source column simply waits in bronze
  until you add it on purpose: `ALTER TABLE silver.patients ADD COLUMN
  preferred_language STRING`, plus a cleaning rule and a test.

**Renamed or removed** columns are breaking changes. For CMS, `first_present(...)` in
`cms_cleaning.py` absorbs known renames. For anything else the job fails on a missing
column, which is the right outcome: fix forward, then replay from bronze.

## 5. Write-audit-publish (preview)

In chapter 07, checks run after the write, so for a moment bad data is visible. The
**write-audit-publish** (WAP) pattern fixes this with Iceberg **branches**: write to
a hidden branch, run checks against it, and only then publish to `main`:

```python
spark.sql("ALTER TABLE silver.hospitals SET TBLPROPERTIES ('write.wap.enabled'='true')")
spark.sql("ALTER TABLE silver.hospitals CREATE BRANCH IF NOT EXISTS audit")

spark.conf.set("spark.wap.branch", "audit")       # writes now go to the audit branch
# ... write the new CMS snapshot into silver.hospitals as usual ...
audited = spark.read.option("branch", "audit").table("silver.hospitals")
# ... run_checks(spark, "silver.hospitals", audited, checks) ...
spark.conf.unset("spark.wap.branch")
spark.sql("CALL lakehouse.system.fast_forward('silver.hospitals', 'main', 'audit')")  # publish
```

Readers on `main` never see unaudited data. That fits CMS snapshots especially well:
a broken release file never reaches the dashboards. Try converting `build_cms` in
`build_silver.py` to this pattern as an advanced exercise. (WAP works with writes
that append to or modify the table, like MERGE and INSERT OVERWRITE. Check the
Iceberg docs for how `createOrReplace` behaves on a branch.)

## 6. Knowing when something's wrong

| Signal | Where | Alert when |
|---|---|---|
| Task failures | Airflow | Any failure after retries: add `on_failure_callback` → Slack/e-mail |
| Freshness | Superset tile (chapter 11), `fresh_within` checks | Newest `_silver_loaded_at` older than 2× the schedule |
| Data quality | `ops.dq_results` dashboard | Any `error`; `warn` counts trending up |
| Quarantine volume | `quarantine.*` | Sudden spike = a source changed |
| Volume | Rows per run in bronze snapshots | Zero rows for hours = source or ingestion broken |
| CMS staleness | `max(cms_version)` in silver | Older than ~6 months = the download or the API changed |
| Run duration | Airflow task durations (Gantt view) | Creeping up = compaction not running or data growing |

## 7. Backups

The two things you can't regenerate are the **object storage** (bucket `warehouse`)
and the **catalog database** (the `iceberg-catalog` volume, which holds the pointer
to every table's current metadata). Lose the catalog and the files are still there,
but no engine knows which metadata file is current. In the cloud you'd use a managed
catalog and versioned buckets. Locally:

```bash
$ docker run --rm -v lakehouse_iceberg-catalog:/c -v "$PWD":/b alpine \
    tar czf /b/catalog-backup.tgz -C /c .
```

## Checkpoint

- Maintenance reduced file and snapshot counts.
- You've rolled a table back and replayed silver and gold from bronze.
- You know what to change when a source adds a column.

```bash
$ git add -A && git commit -m "Operations"
```

Next: [13 · Deploy for free →](13-deploy-oracle-free.md)
