# 01 · Development environment

> **Goal:** install the tools, create the project skeleton and configure PyCharm.

## 1. Install the tools

### Docker

Every service runs in a container.

- **macOS / Windows:** install **Docker Desktop**. Then open **Settings → Resources**
  and give it **at least 8 GB memory** (10 GB+ if you have 16 GB RAM) and 4 CPUs.
- **Linux:** install Docker Engine and the Compose plugin from docs.docker.com.

```bash
$ docker --version
$ docker compose version
```

### Java (for Spark)

Spark runs on the JVM. Spark 4.1 needs **Java 17 or 21**.

- macOS: `brew install --cask temurin@17`
- Windows: install *Eclipse Temurin 17* from adoptium.net (tick "Set JAVA_HOME")
- Linux (Debian/Ubuntu): `sudo apt install openjdk-17-jdk`

```bash
$ java -version          # should print 17.x or 21.x
```

### Python 3.12

PySpark 4.1 supports several Python versions; we use **3.12** everywhere (it also
matches the Airflow image).

- macOS: `brew install python@3.12`
- Windows: python.org installer (tick "Add to PATH")
- Linux: `sudo apt install python3.12 python3.12-venv`, or use `pyenv`

### PyCharm

Community edition is enough. Professional adds a Database tool window and better
Docker integration, both nice but optional.

## 2. Create the project

```bash
$ mkdir -p ~/projects/lakehouse && cd ~/projects/lakehouse
$ git init
$ mkdir -p src/lakehouse/{jobs,transform,quality,ops,source,model} dags tests/fixtures \
           infra/{airflow,superset,trino/catalog,source-db} data/landing
$ touch src/lakehouse/__init__.py src/lakehouse/{jobs,transform,quality,ops,source,model}/__init__.py
```

> **Windows:** run these in *Git Bash* (installed with Git for Windows), or create
> the folders in PyCharm with **right-click → New → Directory / Python Package**.

`data/landing/` will hold the raw files downloaded from CMS. It's in `.gitignore`:
data doesn't belong in git, and the files can always be downloaded again.

Why `src/lakehouse/` and not just loose scripts? It makes `lakehouse` an importable
package. The same import (`from lakehouse.spark import get_spark`) then works in
PyCharm, in pytest and inside the Airflow container.

### Dependencies

**`requirements.txt`**

```text
pyspark>=4.1.3,<4.2
psycopg[binary]>=3.2
trino>=0.330
pytest>=8
```

### Ignore list

**`.gitignore`**

```gitignore
.venv/
__pycache__/
*.pyc
.idea/
.pytest_cache/
spark-warehouse/
metastore_db/
derby.log
# keep real secrets out of git (the tutorial .env is local-only demo values)
.env.prod
# downloaded CMS files (re-downloadable, large)
data/
```

### Local credentials

**`.env`**

```bash
# Local-only credentials for the tutorial stack. Never reuse these anywhere real.
S3_ACCESS_KEY=lakeadmin
S3_SECRET_KEY=lakeadmin-secret
AWS_REGION=us-east-1

SOURCE_USER=ehr
SOURCE_PASSWORD=ehr

# Linux only: your user id (run `id -u`), so Airflow can write to ./data/landing
AIRFLOW_UID=50000

SUPERSET_SECRET_KEY=change-me-to-a-long-random-string
```

Docker Compose reads `.env` automatically. These are throwaway local values; in
chapter 13 you'll replace them for the cloud.

## 3. Open it in PyCharm

1. **File → Open…** → `~/projects/lakehouse`.
2. **Create the virtualenv:** *Settings → Project → Python Interpreter → Add
   Interpreter → Add Local Interpreter → Virtualenv → New*, base **Python 3.12**,
   location `.venv`.
3. Open the terminal tool window (it activates `.venv` automatically) and install:

   ```bash
   $ pip install -r requirements.txt
   ```

4. **Mark the source root:** right-click `src` → **Mark Directory as → Sources
   Root**. PyCharm now resolves `import lakehouse…`.
5. **Test runner:** *Settings → Tools → Python Integrated Tools → Default test
   runner: pytest*.
6. **Run configuration template** (saves time later): *Run → Edit Configurations… →
   Edit configuration templates… → Python*:
   - Working directory: the project root
   - Tick **Add source roots to PYTHONPATH**
   - Environment variables: `PYSPARK_PYTHON=python` (avoids Spark picking up a
     different Python on some machines)

   Also do the same for the **pytest** template (*Python tests → pytest*).

To run a module the way the tutorial does (`python -m lakehouse.jobs.bootstrap`):
create a Python run configuration, switch **Script path** to **Module name**, and
enter `lakehouse.jobs.bootstrap`.

## 4. Verify PySpark works

Create a scratch file (*File → New → Scratch File → Python*) and run it:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[*]").appName("hello").getOrCreate()
spark.range(5).show()
print(spark.version)
spark.stop()
```

## Checkpoint

You see a table with ids 0–4 and a version starting with `4.1`.

If you get `JAVA_HOME is not set` or `Unable to locate a Java Runtime`: Java isn't
installed or isn't on PATH. Set `JAVA_HOME` in the run configuration's environment
variables (e.g. `/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home` on
macOS) and see [Appendix A](appendix-a-troubleshooting.md).

Commit your progress:

```bash
$ git add -A && git commit -m "Project skeleton"
```

Next: [02 · Storage and catalog →](02-storage-and-catalog.md)
