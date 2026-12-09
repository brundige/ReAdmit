# Appendix A · Troubleshooting

Find the symptom, try the fix. When in doubt: **read the full error** (the real cause
is usually the *last* "Caused by:" in a Java stack trace) and check
`docker compose logs <service>`.

## Environment

**`JAVA_HOME is not set` / `Unable to locate a Java Runtime` / `Java gateway process
exited before sending its port number`**
Java isn't installed or isn't visible to PyCharm. Install JDK 17 or 21, then set
`JAVA_HOME` in the run configuration's environment variables. On macOS,
`/usr/libexec/java_home -v 17` prints the path.

**`UnsupportedClassVersionError` or errors mentioning class file version 61/65**
Wrong Java version (often Java 8 or 11 is first on PATH). Spark 4.1 needs 17+.

**Python worker errors like `Python in worker has different version`**
Set `PYSPARK_PYTHON` to your venv's python in the run configuration (chapter 01).

**Windows: `winutils.exe` / `HADOOP_HOME` warnings**
Usually harmless for our setup (we never write to the local file system through
Hadoop). If a job fails on it, run your code inside WSL2 instead. Docker Desktop
uses WSL2 anyway.

## Spark ↔ Iceberg ↔ storage

**First run hangs at `:: resolving dependencies ::`**
Spark is downloading jars from Maven Central. Wait; it takes a minute or two once. If
it fails, you may be behind a proxy. Check internet access to `repo1.maven.org`.

**`ClassNotFoundException: org.apache.iceberg.spark.SparkCatalog`**
The packages weren't loaded, usually because a SparkSession already existed when
`get_spark` ran (config is ignored for an existing session). Restart the Python
console.

**`Connection refused` to `localhost:8181` or `localhost:9000`**
The containers aren't up: `docker compose ps`. In Airflow tasks the hosts must be
`iceberg-rest` and `rustfs`, not `localhost` (check the `airflow` service
environment).

**`NoSuchBucket` / `The specified bucket does not exist`**
`create-buckets` didn't run or failed: `docker compose logs create-buckets`, then
`docker compose up create-buckets`.

**`SignatureDoesNotMatch` / `InvalidAccessKeyId` / 403 from S3**
Credentials differ between `.env`, RustFS and Spark. Values come from `.env` for
containers and from `config.py` defaults for PyCharm. Keep them identical, or set
`S3_ACCESS_KEY`/`S3_SECRET_KEY` in the run configuration.

**Errors mentioning checksums, `x-amz-checksum`, `Content-MD5` or
`XAmzContentSHA256Mismatch`**
The S3 client is sending checksum headers the server doesn't accept. The
`AWS_REQUEST_CHECKSUM_CALCULATION=when_required` env vars (containers) and the
`-Daws.requestChecksumCalculation=when_required` Java option in `spark.py` handle
this. Make sure both are present.

**`UnknownHostException: warehouse.localhost` or `warehouse.rustfs`**
Virtual-host style addressing is being used. Check `s3.path-style-access=true` in
`spark.py` and `CATALOG_S3_PATH__STYLE__ACCESS: "true"` in the REST catalog.

**Tables vanished after restarting containers**
The REST catalog lost its database: make sure `CATALOG_URI` points to a file on the
`iceberg-catalog` volume and that you didn't run `docker compose down -v`.

**`Table already exists` on the first run of a job after an earlier crash**
A previous run created the table and failed later. Safe to just re-run; `append`
checks `table_exists` first.

**`MERGE` fails with "multiple source rows matched"**
The staged data has duplicate keys. `latest_per_key` should prevent this, so check
the keys in `SOURCE_TABLES` match the real primary key.

**`Cannot write incompatible data … too many data columns`**
The source added a column. See chapter 12 § Schema changes.

## Postgres source

**`password authentication failed for user "ehr"`**
The volume was initialised with different credentials. Reset:
`docker compose rm -sf source-db && docker volume rm lakehouse_source-db-data && docker compose up -d source-db`.

**Schema changes in `01_schema.sql` don't apply**
Init scripts only run on an empty data volume. Reset as above.

**`generator` fails with `No CMS 'hospitals' file in …/data/landing`**
The simulator picks its hospitals from the CMS files. Run
`python -m lakehouse.source.cms` first, from the project root (the landing path is
relative to where you run it unless `LANDING_DIR` is set).

**`ingest_bronze` always says "no changes" right after generating data**
That's the 60-second lag (chapter 05). Wait a minute, or set
`INGEST_LAG_SECONDS=5` while experimenting.

## CMS downloads

**`HTTP Error 403` / `URLError` / timeouts from data.cms.gov**
A proxy or firewall is blocking Python, or CMS is briefly unavailable (the DAG
retries 3 times). Workaround: download the CSV in your browser from the dataset page
and register it: `python -m lakehouse.source.cms --dataset hrrp --file ~/Downloads/<file>.csv`.

**`KeyError: 'modified'` or `no CSV distribution in metastore response`**
CMS changed its metadata format. Open the metastore URL from chapter 04 in a browser,
find the new field names, and adjust `fetch_metadata` in `source/cms.py`.

**`[cms] ... already have version` but the file looks wrong or truncated**
A complete download always has `_metadata.json`. Delete the version folder in
`data/landing/cms/<dataset>/` and run the downloader again.

**`AnalysisException: ... cannot resolve 'facility_id'` (or another column) in silver**
CMS renamed a header in a new release. Look at the new header
(`spark.table("bronze.cms_hospitals").columns`) and add the new name to the matching
`first_present(...)` call in `cms_cleaning.py`.

**`[CAST_INVALID_INPUT] The value 'N/A' ... cannot be cast`**
A plain `cast` met a CMS placeholder under Spark 4's ANSI mode. Use the `number(...)`
helper (`try_cast`) from `cms_cleaning.py` instead.

**Airflow `download_new_versions` fails with `Permission denied: '/opt/airflow/landing/...'`**
Linux only: set `AIRFLOW_UID=$(id -u)` in `.env` and recreate the container
(`docker compose up -d airflow`).

**Readmission rates are 0 % everywhere**
The mart only counts stays whose 30-day window has closed. If you generated fewer
than ~35 simulated days, nothing is observable yet. Run
`python -m lakehouse.source.generator --ticks 60`.

## Airflow

**DAG doesn't appear in the UI**
Wait ~30 s for the DAG processor. Then:
`docker compose exec airflow airflow dags list-import-errors`.

**Task fails with `ModuleNotFoundError: No module named 'lakehouse'`**
`PYTHONPATH=/opt/airflow/src` is missing, or the `./src` bind mount path is wrong.

**Task killed with exit code -9 / `Killed`**
Out of memory. Give Docker more memory, lower `SPARK_DRIVER_MEMORY`, or set
`AIRFLOW__CORE__PARALLELISM: "1"`.

**Permission denied writing to `/opt/airflow/ivy`**
The volume was created before the Dockerfile created the folder. Rebuild and recreate
the volume: `docker compose rm -sf airflow && docker volume rm lakehouse_airflow-ivy &&
docker compose up -d --build airflow`.

**Airflow asks for a login**
`AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS` didn't apply. The standalone command
also writes a generated password: look for "Password for user" in
`docker compose logs airflow`, or check
`/opt/airflow/simple_auth_manager_passwords.json.generated` in the container.

**Two runs fighting over watermarks**
You ran a job by hand while the DAG was running. Keep `max_active_runs=1` and pause
the DAG before manual runs.

## Trino

**Trino fails at start-up with `Configuration property 'fs.s3.enabled' was not used`**
or similar: you're on Trino ≤ 480. Use `fs.native-s3.enabled=true` instead (or pin
`trinodb/trino:481` or newer). Conversely, on 481+ `fs.native-s3.enabled` is the
unknown one.

**`ICEBERG_FILESYSTEM_ERROR` while metadata queries work**
Trino can reach the catalog but not storage: check `s3.endpoint`,
`s3.path-style-access=true` and the credentials env vars on the `trino` service.

**Trino exits with `OutOfMemoryError`**
Mount a smaller `jvm.config` (chapter 13) or give Docker more memory.

## Superset

**Trino is not in the database list / `Could not load database driver: TrinoEngineSpec`**
The driver didn't install into `/app/.venv`. Rebuild with
`docker compose build --no-cache superset` and check the build output for the
`uv pip install` step. Verify with
`docker compose exec superset /app/.venv/bin/python -c "import trino"`.

**`Connection refused` when testing the Trino connection**
Use `trino://superset@trino:8080/lakehouse`: service name `trino` and *internal*
port 8080, not `localhost:8081`.

**`superset fab create-admin` fails on start-up**
Newer Superset versions may change the CLI. Remove that line, start the container,
then run `docker compose exec superset superset fab create-admin` interactively (or
check the Superset docs for the current command).

**Charts don't update**
Superset caches query results. Use **Force refresh** in the dashboard menu, and set
an auto-refresh interval.

## Reset everything

```bash
$ docker compose down -v      # deletes ALL data volumes: storage, catalog, databases
$ docker compose up -d --build
$ python -m lakehouse.jobs.bootstrap
```
