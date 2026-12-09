# 02 · Object storage and the Iceberg catalog

> **Goal:** run S3-compatible storage and an Iceberg REST catalog in Docker: the
> foundation every other piece writes to.

## Concepts

### Object storage

Lakehouse data lives in **object storage** (Amazon S3, Azure Blob, Google Cloud
Storage). It's cheap, effectively unlimited and highly durable. You store
*objects* (files) in *buckets*, addressed by keys like
`s3://warehouse/silver/encounters/data/00001.parquet`.

Locally we use **RustFS**, an open-source server that speaks the S3 API, so our code
is identical to what would run against real S3.

> **Why not MinIO?** Many older tutorials use MinIO. Its community edition stopped
> publishing Docker images in late 2025 and the project was archived in 2026, so
> `docker pull minio/minio` no longer works. RustFS is a drop-in alternative.

### What Iceberg adds

A folder of Parquet files is not a table: there's no way to update a row, no
transactions, and readers can see half-written data. **Apache Iceberg** adds a
metadata layer:

```text
s3://warehouse/silver/encounters/
├── metadata/
│   ├── v3.metadata.json      ← schema, partitioning, list of snapshots
│   ├── snap-...avro          ← manifest list: which manifests make up a snapshot
│   └── ...-m0.avro           ← manifest: which data files, with column stats
└── data/
    └── 00000-...parquet      ← the actual rows
```

Every write creates a new **snapshot** and atomically swaps the table's pointer to
the new metadata file. That one atomic swap gives you ACID transactions, consistent
reads and time travel (older snapshots are still there).

### The catalog

Something has to store *"table `silver.encounters` → its current metadata file is
`v3.metadata.json`"* and perform that atomic swap. That's the **catalog**. Spark and
Trino both talk to the same catalog, so they always agree on what the tables are.

We use the **Iceberg REST catalog**: an HTTP API that's become the standard way for
engines to talk to a catalog. Locally we run the reference implementation
(`apache/iceberg-rest-fixture`), which stores its own bookkeeping in a small SQLite
file. In production you'd use Apache Polaris, AWS Glue, Unity Catalog, Nessie or
similar; they all speak the same REST protocol, so your Spark code doesn't change.

## Steps

### 1. Create `docker-compose.yml`

Start with three services. You'll add more in later chapters.

```yaml
# docker-compose.yml
name: lakehouse

x-s3-env: &s3-env
  AWS_ACCESS_KEY_ID: ${S3_ACCESS_KEY}
  AWS_SECRET_ACCESS_KEY: ${S3_SECRET_KEY}
  AWS_REGION: ${AWS_REGION}
  AWS_REQUEST_CHECKSUM_CALCULATION: when_required
  AWS_RESPONSE_CHECKSUM_VALIDATION: when_required

services:
  # ---------------------------------------------------------------- storage
  rustfs:
    image: rustfs/rustfs:latest
    command: /data
    environment:
      RUSTFS_ACCESS_KEY: ${S3_ACCESS_KEY}
      RUSTFS_SECRET_KEY: ${S3_SECRET_KEY}
      RUSTFS_ADDRESS: ":9000"
      RUSTFS_CONSOLE_ADDRESS: ":9001"
      RUSTFS_CONSOLE_ENABLE: "true"
    ports:
      - "9000:9000"   # S3 API
      - "9001:9001"   # web console
    volumes:
      - rustfs-data:/data

  create-buckets:
    image: amazon/aws-cli:latest
    depends_on:
      - rustfs
    environment:
      <<: *s3-env
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        until aws --endpoint-url http://rustfs:9000 s3 ls >/dev/null 2>&1; do
          echo "waiting for rustfs..."; sleep 2
        done
        aws --endpoint-url http://rustfs:9000 s3 mb s3://warehouse || true
        echo "bucket ready"
    restart: "no"

  # ---------------------------------------------------------------- catalog
  iceberg-rest:
    image: apache/iceberg-rest-fixture:latest
    user: root   # so it can write its SQLite file into the volume
    depends_on:
      - create-buckets
    environment:
      <<: *s3-env
      CATALOG_CATALOG__IMPL: org.apache.iceberg.jdbc.JdbcCatalog
      CATALOG_URI: jdbc:sqlite:file:/catalog/iceberg_catalog.db
      CATALOG_WAREHOUSE: s3://warehouse/
      CATALOG_IO__IMPL: org.apache.iceberg.aws.s3.S3FileIO
      CATALOG_S3_ENDPOINT: http://rustfs:9000
      CATALOG_S3_PATH__STYLE__ACCESS: "true"
    ports:
      - "8181:8181"
    volumes:
      - iceberg-catalog:/catalog

volumes:
  rustfs-data:
  iceberg-catalog:
```

Line by line, the non-obvious parts:

- **`x-s3-env: &s3-env`** is a YAML *anchor*: a block of settings defined once and
  merged into several services with `<<: *s3-env`. Keeps the credentials in one place.
- **`AWS_REQUEST_CHECKSUM_CALCULATION: when_required`**: recent AWS SDKs add extra
  checksum headers that some S3-compatible servers reject. This tells the SDK to send
  them only when an operation requires it.
- **`create-buckets`** is a one-shot container: it waits for RustFS, creates the
  `warehouse` bucket, and exits. Seeing it as `Exited (0)` is correct.
- **`CATALOG_*` variables** configure the REST catalog. The naming convention: drop
  `CATALOG_`, `__` becomes `-`, `_` becomes `.`. So `CATALOG_S3_PATH__STYLE__ACCESS`
  → `s3.path-style-access`.
- **Path-style access** means URLs like `http://rustfs:9000/warehouse/key` instead
  of `http://warehouse.rustfs:9000/key`. Local S3 servers need path style.
- **`CATALOG_URI: jdbc:sqlite:file:/catalog/...`** stores the catalog in a file on a
  volume. Without it the fixture keeps everything in memory, and restarting the
  container would "forget" every table (the data files would still be in RustFS, but
  orphaned).
- **Named volumes** (`rustfs-data`, `iceberg-catalog`) persist across restarts.
  `docker compose down` keeps them; `docker compose down -v` deletes them. That's
  your "reset everything" button.

### 2. Start it

```bash
$ docker compose up -d rustfs create-buckets iceberg-rest
$ docker compose ps -a
```

### 3. Verify

**Storage console:** open http://localhost:9001 and log in with `lakeadmin` /
`lakeadmin-secret`. You should see an empty `warehouse` bucket.

**Catalog API:**

```bash
$ curl -s http://localhost:8181/v1/config
$ curl -s http://localhost:8181/v1/namespaces
```

The first returns a small JSON config, the second `{"namespaces":[]}`.

**Logs** if something's off:

```bash
$ docker compose logs create-buckets
$ docker compose logs iceberg-rest | tail -50
```

## Checkpoint

- `rustfs` and `iceberg-rest` show **Up**, `create-buckets` shows **Exited (0)**.
- The `warehouse` bucket exists.
- `curl localhost:8181/v1/namespaces` returns an empty list.

> **PyCharm tip:** the **Services** tool window (*View → Tool Windows → Services*)
> shows your Compose containers once Docker is connected (*Settings → Build,
> Execution, Deployment → Docker*). You can start, stop and view logs there.

```bash
$ git add -A && git commit -m "Storage and catalog"
```

Next: [03 · Spark meets Iceberg →](03-spark-and-iceberg.md)
