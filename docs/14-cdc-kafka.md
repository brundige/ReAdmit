# 14 · Next level: change data capture with Kafka

> **Goal:** replace query-based ingestion with **log-based CDC**: every insert,
> update *and delete* streamed from Postgres through Kafka into bronze by Spark
> Structured Streaming.

This is the most advanced chapter. Do it once the rest of the pipeline runs reliably.
Budget extra memory: Kafka and Kafka Connect add about 2 GB.

## Concepts

### What watermarks can't do

Chapter 05's approach has three blind spots:

1. **Hard deletes.** A deleted row simply stops appearing in `SELECT` results.
2. **Intermediate states.** An encounter that went `admitted → discharged` between two
   runs shows up only as `shipped`.
3. **Source load.** Every run queries the production database.

### Log-based CDC

Every database writes a **transaction log** (Postgres: the WAL) before changing data.
**Debezium** reads that log and turns each row change into an event:

```json
{"before": {"encounter_id": 42, "status": "admitted"},
 "after":  {"encounter_id": 42, "status": "discharged"},
 "op": "u", "ts_ms": 1765290000000, "source": {"lsn": 2840192}}
```

`op` is `c` (create), `u` (update), `d` (delete) or `r` (snapshot read). Events go to
**Kafka**, a durable, ordered log that many consumers can read at their own pace.

```mermaid
flowchart LR
    PG[(Postgres WAL)] --> DBZ[Debezium<br/>Kafka Connect]
    DBZ --> K[(Kafka topics<br/>ehr.public.encounters, ...)]
    K --> SS[Spark Structured Streaming<br/>availableNow]
    SS --> BR[bronze.cdc_encounters]
    BR --> SV[silver.encounters_cdc<br/>MERGE incl. DELETE]
```

### Streaming, but scheduled

Spark **Structured Streaming** tracks exactly which Kafka offsets it has processed in
a **checkpoint**. With `trigger(availableNow=True)` the query processes everything
available, commits, and **stops**. A stream that runs like a batch job, so Airflow can
schedule it just like the others, with exactly-once bookkeeping for free.

## Steps

### 1. Enable logical replication in Postgres

Debezium needs `wal_level=logical`. Add a `command` to the `source-db` service:

```yaml
  source-db:
    image: postgres:17
    command: ["postgres", "-c", "wal_level=logical"]
    # ... rest unchanged
```

```bash
$ docker compose up -d source-db          # recreates the container, data volume kept
$ docker compose exec source-db psql -U ehr -d ehr -c "SHOW wal_level"
```

### 2. Add Kafka and Kafka Connect (Debezium)

```yaml
  kafka:
    image: apache/kafka:4.1.0
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:29092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
    ports:
      - "29092:29092"

  kafka-connect:
    image: quay.io/debezium/connect:3.2
    depends_on:
      - kafka
      - source-db
    environment:
      BOOTSTRAP_SERVERS: kafka:9092
      GROUP_ID: connect-cluster
      CONFIG_STORAGE_TOPIC: connect_configs
      OFFSET_STORAGE_TOPIC: connect_offsets
      STATUS_STORAGE_TOPIC: connect_statuses
      CONFIG_STORAGE_REPLICATION_FACTOR: 1
      OFFSET_STORAGE_REPLICATION_FACTOR: 1
      STATUS_STORAGE_REPLICATION_FACTOR: 1
    ports:
      - "8083:8083"
```

> **Versions:** check quay.io/debezium/connect and hub.docker.com/r/apache/kafka for
> the newest tags; any recent 3.x Debezium with a 4.x Kafka works.

Two listeners: containers use `kafka:9092`, and your laptop (PyCharm) uses
`localhost:29092`. Kafka tells clients which address to reconnect to (*advertised
listeners*), so each side needs one that resolves for it.

```bash
$ docker compose up -d kafka kafka-connect
$ curl -s localhost:8083/connector-plugins | grep -o PostgresConnector
```

### 3. Register the Postgres connector

Save as `infra/debezium/ehr-connector.json`:

```json
{
  "name": "ehr-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "source-db",
    "database.port": "5432",
    "database.user": "ehr",
    "database.password": "ehr",
    "database.dbname": "ehr",
    "topic.prefix": "ehr",
    "table.include.list": "public.patients,public.encounters",
    "slot.name": "ehr_slot",
    "publication.autocreate.mode": "filtered",
    "decimal.handling.mode": "string",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false"
  }
}
```

- `table.include.list` names only the clinical tables. The simulator's `sim_*`
  bookkeeping tables are never captured.
- `decimal.handling.mode: string`: by default Debezium encodes `NUMERIC` as base64
  bytes. Strings are far easier to cast.
- `schemas.enable: false`: plain JSON messages without an embedded schema envelope.
- On first start Debezium takes a **snapshot** (`op = "r"`) of existing rows, then
  streams changes.

```bash
$ curl -s -X POST -H "Content-Type: application/json" \
       --data @infra/debezium/ehr-connector.json localhost:8083/connectors
$ curl -s localhost:8083/connectors/ehr-connector/status
```

Peek at a topic:

```bash
$ docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:9092 --topic ehr.public.encounters --from-beginning --max-messages 3
```

### 4. Stream Kafka into bronze

**`src/lakehouse/jobs/ingest_cdc.py`**

```python
"""(Chapter 14) Change-data-capture ingestion: Kafka (Debezium) -> bronze.

Debezium writes one Kafka message per row change:
    {"before": {...} | null, "after": {...} | null,
     "op": "c" | "u" | "d" | "r", "ts_ms": 1765290000000, "source": {"lsn": ...}}

This job reads every topic that has new messages since the last run
(Structured Streaming checkpoint), stores each change in bronze.cdc_<table>
and then stops - trigger(availableNow=True) turns a stream into a
scheduled batch job.

Run:  python -m lakehouse.jobs.ingest_cdc
"""
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType

from lakehouse.config import SOURCE_TABLES
from lakehouse.spark import get_spark

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
CHECKPOINT_DIR = os.getenv("CDC_CHECKPOINT_DIR", os.path.expanduser("~/lakehouse-checkpoints"))
TOPIC_PREFIX = "ehr.public."

# Parse row images as map<string,string>: one schema works for every table,
# and silver casts each column to its real type.
ENVELOPE = StructType([
    StructField("before", MapType(StringType(), StringType())),
    StructField("after", MapType(StringType(), StringType())),
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField("source", StructType([StructField("lsn", LongType())])),
])


def parse_debezium(raw: DataFrame) -> DataFrame:
    """Kafka rows (value bytes) -> one row per change with op, ordering info and data."""
    evt = F.from_json(F.col("value").cast("string"), ENVELOPE)
    return (
        raw.select(evt.alias("e"), "topic", "partition", "offset")
        .where(F.col("e").isNotNull())  # tombstones / non-JSON messages
        .select(
            F.regexp_replace("topic", f"^{TOPIC_PREFIX}", "").alias("table_name"),
            F.col("e.op").alias("op"),
            F.timestamp_millis(F.col("e.ts_ms")).alias("source_ts"),
            F.col("e.source.lsn").alias("lsn"),
            # deletes only have a "before" image
            F.coalesce(F.col("e.after"), F.col("e.before")).alias("data"),
            F.col("partition").alias("_kafka_partition"),
            F.col("offset").alias("_kafka_offset"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )


def run_table(spark, table: str) -> None:
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", f"{TOPIC_PREFIX}{table}")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    query = (
        parse_debezium(raw).drop("table_name")
        .writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, f"cdc_{table}"))
        .trigger(availableNow=True)
        .toTable(f"bronze.cdc_{table}")
    )
    query.awaitTermination()
    print(f"[cdc] {table}: {query.lastProgress and query.lastProgress['numInputRows']} new change(s)")


def main() -> None:
    import pyspark

    from lakehouse import spark as spark_module
    # The Kafka source ships separately from Spark; match the PySpark version.
    spark_module.PACKAGES.append(
        f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}")
    spark = get_spark("ingest_cdc")
    for table in SOURCE_TABLES:
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS bronze.cdc_{table} (
                op STRING, source_ts TIMESTAMP, lsn BIGINT, data MAP<STRING, STRING>,
                _kafka_partition INT, _kafka_offset BIGINT, _ingested_at TIMESTAMP
            ) USING iceberg PARTITIONED BY (days(_ingested_at))
        """)
        run_table(spark, table)
    spark.stop()


if __name__ == "__main__":
    main()
```

Points worth understanding:

- The value is parsed as `map<string,string>`, **one schema for every table**.
  Spark's JSON parser keeps numbers as their text, and silver casts them properly.
- Deletes have no `after`, so `coalesce(after, before)` keeps the key.
- The Kafka source isn't bundled with Spark, so the job adds
  `spark-sql-kafka-0-10` matching your PySpark version.
- The checkpoint directory is what makes it exactly-once. Delete it and the next run
  re-reads from the earliest offset.

Test the parser without Kafka:

**`tests/test_cdc.py`**

```python
import json

from pyspark.sql import functions as F

from lakehouse.jobs.ingest_cdc import parse_debezium
from lakehouse.transform.cdc_silver import latest_change_per_key, merge_sql


def _msg(payload) -> bytearray:
    return bytearray(json.dumps(payload).encode()) if payload is not None else None


def test_parse_debezium_handles_insert_update_delete(spark):
    msgs = [
        {"before": None, "after": {"encounter_id": 1, "status": "admitted", "facility_id": "010001"},
         "op": "c", "ts_ms": 1765290000000, "source": {"lsn": 100}},
        {"before": None, "after": {"encounter_id": 1, "status": "discharged", "facility_id": "010001"},
         "op": "u", "ts_ms": 1765290060000, "source": {"lsn": 200}},
        {"before": {"encounter_id": 1, "status": None, "facility_id": None}, "after": None,
         "op": "d", "ts_ms": 1765290120000, "source": {"lsn": 300}},
        None,  # tombstone message that follows a delete
    ]
    raw = spark.createDataFrame(
        [(_msg(m), "ehr.public.encounters", 0, i) for i, m in enumerate(msgs)],
        "value binary, topic string, partition int, offset long",
    )
    rows = parse_debezium(raw).orderBy("lsn").collect()

    assert [r.op for r in rows] == ["c", "u", "d"]
    assert rows[0].table_name == "encounters"
    # numbers come through as strings, ready for silver to cast; text keeps leading zeros
    assert rows[1].data["encounter_id"] == "1" and rows[1].data["facility_id"] == "010001"
    assert rows[2].data["encounter_id"] == "1"  # delete keeps the key from "before"


def test_latest_change_per_key_keeps_last_and_flags_deletes(spark):
    changes = spark.createDataFrame(
        [("c", 100, {"encounter_id": "1", "status": "admitted", "admit_ts": "2026-12-09T10:00:00Z"}),
         ("u", 200, {"encounter_id": "1", "status": "discharged", "admit_ts": "2026-12-09T10:00:00Z"}),
         ("c", 150, {"encounter_id": "2", "status": "admitted", "admit_ts": "2026-12-09T10:05:00Z"}),
         ("d", 300, {"encounter_id": "2"})],
        "op string, lsn long, data map<string,string>",
    ).withColumn("source_ts", F.current_timestamp())
    rows = {r.encounter_id: r for r in latest_change_per_key(changes, "encounters", "encounter_id").collect()}

    assert rows[1].status == "discharged" and not rows[1].is_deleted
    assert rows[1].admit_ts.year == 2026
    assert rows[2].is_deleted
    assert "THEN DELETE" in merge_sql("silver.encounters_cdc", "encounter_id", ["encounter_id", "status"])
```

Run it:

```bash
$ pytest -q tests/test_cdc.py
$ python -m lakehouse.jobs.ingest_cdc
```

### 5. Apply changes, including deletes, to silver

**`src/lakehouse/transform/cdc_silver.py`**

```python
"""(Chapter 14) Turn CDC change rows into typed silver rows, including deletes."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# How to cast each column of the map<string,string> payload, per table
TYPES = {
    "encounters": {"encounter_id": "bigint", "patient_id": "bigint", "facility_id": "string",
                   "condition": "string", "primary_dx": "string", "status": "string",
                   "admit_ts": "timestamp", "discharge_ts": "timestamp",
                   "discharge_disposition": "string", "updated_at": "timestamp"},
}


def latest_change_per_key(changes: DataFrame, table: str, key: str) -> DataFrame:
    """Typed columns + `is_deleted`, keeping only the last change (highest LSN) per key."""
    typed = changes.select(
        *[F.col("data")[c].cast(t).alias(c) for c, t in TYPES[table].items()],
        (F.col("op") == "d").alias("is_deleted"),
        "lsn",
        "source_ts",
    )
    w = Window.partitionBy(key).orderBy(F.col("lsn").desc_nulls_last(), F.col("source_ts").desc())
    return typed.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def merge_sql(target: str, key: str, columns: list[str]) -> str:
    """MERGE that applies inserts, updates and deletes from the `_cdc_staged` view."""
    sets = ", ".join(f"t.{c} = s.{c}" for c in columns)
    cols = ", ".join(columns)
    vals = ", ".join(f"s.{c}" for c in columns)
    return f"""
        MERGE INTO {target} t
        USING _cdc_staged s
        ON t.{key} = s.{key}
        WHEN MATCHED AND s.is_deleted THEN DELETE
        WHEN MATCHED THEN UPDATE SET {sets}
        WHEN NOT MATCHED AND NOT s.is_deleted THEN INSERT ({cols}) VALUES ({vals})
    """
```

**`src/lakehouse/jobs/build_silver_cdc.py`**

```python
"""(Chapter 14) Apply CDC changes for encounters to silver.encounters_cdc, deletes included.

Run:  python -m lakehouse.jobs.build_silver_cdc
"""
from pyspark.sql import functions as F

from lakehouse.ops import tables, watermarks
from lakehouse.spark import get_spark
from lakehouse.transform.cdc_silver import TYPES, latest_change_per_key, merge_sql

PIPELINE = "silver_cdc"
TABLE, KEY, TARGET = "encounters", "encounter_id", "silver.encounters_cdc"


def main() -> None:
    spark = get_spark("build_silver_cdc")
    watermarks.ensure_table(spark)

    low = watermarks.get_watermark(spark, PIPELINE, TABLE)
    changes = (
        spark.table(f"bronze.cdc_{TABLE}")
        .where(F.col("_ingested_at") > F.lit(low).cast("timestamp"))
        .cache()
    )
    if changes.isEmpty():
        print("[silver_cdc] nothing new")
        return
    high = tables.max_as_string(changes, "_ingested_at")

    latest = latest_change_per_key(changes, TABLE, KEY)
    columns = list(TYPES[TABLE])
    if not tables.table_exists(spark, TARGET):
        # first run: create the table from the non-deleted rows
        tables.append(latest.where("NOT is_deleted").select(*columns), TARGET)
    else:
        latest.createOrReplaceTempView("_cdc_staged")
        spark.sql(merge_sql(TARGET, KEY, columns))

    watermarks.set_watermark(spark, PIPELINE, TABLE, high)
    print(f"[silver_cdc] applied changes up to {high}")
    spark.stop()


if __name__ == "__main__":
    main()
```

Ordering by **LSN** (the position in the WAL) instead of `updated_at` gives the true
order of changes, even for changes within the same millisecond.

```bash
$ python -m lakehouse.jobs.build_silver_cdc
```

### 6. Prove deletes work

```bash
# an encounter "entered in error" is deleted from the EHR
$ docker compose exec source-db psql -U ehr -d ehr \
    -c "DELETE FROM encounters WHERE encounter_id = 1"
$ python -m lakehouse.jobs.ingest_cdc && python -m lakehouse.jobs.build_silver_cdc
```

```python
from lakehouse.spark import get_spark
spark = get_spark("explore")
spark.sql("SELECT op, data FROM bronze.cdc_encounters WHERE data['encounter_id'] = '1'").show(truncate=False)
spark.sql("SELECT * FROM silver.encounters_cdc WHERE encounter_id = 1").show()  # gone
spark.sql("SELECT * FROM silver.encounters WHERE encounter_id = 1").show()      # still there (watermark path can't see deletes)
```

## Wiring it into Airflow

Add `KAFKA_BOOTSTRAP: kafka:9092` and `CDC_CHECKPOINT_DIR: /opt/airflow/checkpoints`
(plus a volume for it) to the `airflow` service, and add `ingest_cdc` and
`build_silver_cdc` tasks to the DAG. When you're confident, add `patients` to `TYPES`,
switch gold to read the `*_cdc` silver tables, and retire `ingest_bronze`. (The CMS
files keep their own ingestion: CDC is for databases, not for published files.)

## Checkpoint

- `bronze.cdc_encounters` contains `r`, `c`, `u` and `d` events.
- A deleted encounter disappears from `silver.encounters_cdc` but not from the
  watermark-based `silver.encounters`.

## Exercises

1. Replication slots hold WAL until consumed. Stop `kafka-connect` for a while,
   generate data, and watch `SELECT * FROM pg_replication_slots` (look at
   `restart_lsn`). Why is an abandoned slot dangerous for a production database?
2. Generalise `TYPES` and `build_silver_cdc` to the `patients` table too.

Next: [15 · Scaling to enterprise →](15-scaling-to-enterprise.md)
