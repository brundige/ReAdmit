# 13 · Deploy for free on Oracle Cloud

> **Goal:** run the whole platform 24/7 on an Oracle Cloud *Always Free* VM, reachable
> only by you, so the pipeline keeps running when your laptop is closed.

## What you get (and the limits)

Oracle's Always Free tier includes Arm-based **Ampere A1** compute. As of August 2026
the allowance is **2 OCPUs and 12 GB of memory in total** (it used to be 4 OCPUs and
24 GB, and many older guides still say that). Free-tier boot volumes come out of a
**200 GB** total block-storage allowance.

Two rules that bite people:

- **Stay within the limits.** If your A1 instances exceed the free allowance, Oracle
  disables them, and deletes them after 30 days unless you upgrade.
- **Capacity varies by region.** "Out of capacity" when creating an A1 instance is
  common. Try another availability domain, or try again later.

12 GB is enough for our stack with a little tuning:

| Service | Approx. memory |
|---|---|
| RustFS + REST catalog + 2× Postgres | ~1 GB |
| Airflow (standalone) | ~1.5 GB |
| Spark job running inside Airflow | ~2 GB (1.5 GB heap) |
| Trino | ~2.5 GB (2 GB heap) |
| Superset | ~1 GB |
| OS + headroom | ~2 GB |

## Steps

### 1. Create the VM

1. Sign up at cloud.oracle.com (a card is required for identity verification; Always
   Free resources aren't charged).
2. **Compute → Instances → Create instance**
   - Image: **Canonical Ubuntu 24.04** (pick the aarch64 build)
   - Shape: **Ampere → VM.Standard.A1.Flex**, **2 OCPUs, 12 GB memory**
   - Boot volume: **100 GB**
   - Networking: create a VCN with a public subnet, assign a public IPv4
   - SSH keys: upload your public key (`~/.ssh/id_ed25519.pub`; create one with
     `ssh-keygen -t ed25519` if needed)
3. Create, then note the public IP.

```bash
$ ssh ubuntu@<PUBLIC_IP>
```

**Leave the firewall alone.** By default only port 22 (SSH) is open, and that's what
we want. You'll reach the web UIs through SSH tunnels, so nothing else is exposed to
the internet.

### 2. Install Docker

On the VM:

```bash
$ curl -fsSL https://get.docker.com | sudo sh
$ sudo usermod -aG docker ubuntu
$ exit                                # log out and back in for the group to apply
$ ssh ubuntu@<PUBLIC_IP>
$ docker run --rm hello-world
```

### 3. Check every image supports Arm

The VM is **arm64**. Most images we use are multi-arch, but check (on the VM):

```bash
$ for img in rustfs/rustfs:latest apache/iceberg-rest-fixture:latest postgres:17 \
             apache/airflow:3.3.2-python3.12 trinodb/trino:481 apache/superset:6.0.0 \
             amazon/aws-cli:latest; do
    printf "%-45s" "$img"; docker buildx imagetools inspect "$img" | grep -q arm64 && echo arm64 || echo MISSING
  done
```

If one says `MISSING`, you can add `platform: linux/amd64` to that service (it runs
under emulation: slow, but fine for a small catalog service) or pick an Arm-native
alternative.

### 4. Get the code there

Push your project to a **private** GitHub repository from your laptop, then on the
VM:

```bash
$ git clone git@github.com:<you>/lakehouse.git      # or https with a token
$ cd lakehouse
```

### 5. Production overrides

Two new files in your project (commit them).

**A smaller Trino heap:**

**`infra/trino/jvm.config`**

```text
-server
-Xmx2G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+HeapDumpOnOutOfMemoryError
-XX:+ExitOnOutOfMemoryError
-Djdk.attach.allowAttachSelf=true
```

**A Compose override** that adds restart policies, binds every port to `127.0.0.1`
only (reachable through SSH tunnels, not the internet), and lowers memory use:

**`docker-compose.prod.yml`**

```yaml
# Overrides for a small always-on server (e.g. Oracle Cloud Always Free: 2 OCPU / 12 GB).
# Use together with the main file:
#   docker compose --env-file .env.prod -f docker-compose.yml -f docker-compose.prod.yml up -d
services:
  rustfs:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:9000:9000"
      - "127.0.0.1:9001:9001"
  iceberg-rest:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:8181:8181"
  source-db:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:5433:5432"
  airflow-db:
    restart: unless-stopped
  airflow:
    restart: unless-stopped
    environment:
      AIRFLOW__CORE__PARALLELISM: "1"      # one Spark JVM at a time
      SPARK_DRIVER_MEMORY: 1536m
    ports: !override
      - "127.0.0.1:8080:8080"
      - "127.0.0.1:4040:4040"
  trino:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:8081:8080"
    volumes:
      - ./infra/trino/jvm.config:/etc/trino/jvm.config:ro
  superset:
    restart: unless-stopped
    ports: !override
      - "127.0.0.1:8088:8088"
```

`!override` replaces the port list from the base file instead of appending to it.

**Real secrets.** On the VM, create `.env.prod` (it's in `.gitignore`):

```bash
$ cp .env .env.prod
$ nano .env.prod      # replace every password and the Superset secret key
```

Generate values with `openssl rand -base64 24`. Also change the Superset admin
password after first login (*Settings → Info / List Users*).

### 6. Start it

```bash
$ docker compose --env-file .env.prod -f docker-compose.yml -f docker-compose.prod.yml up -d --build
$ docker compose ps
$ free -h
```

Make it a shell alias so you don't have to remember it:

```bash
$ echo "alias dc='docker compose --env-file .env.prod -f docker-compose.yml -f docker-compose.prod.yml'" >> ~/.bashrc
$ source ~/.bashrc
$ dc ps
```

`restart: unless-stopped` brings everything back after a VM reboot.

### 7. Reach the UIs through an SSH tunnel

From your laptop:

```bash
$ ssh -N -L 8080:localhost:8080 -L 8088:localhost:8088 -L 8081:localhost:8081 \
      -L 9001:localhost:9001 ubuntu@<PUBLIC_IP>
```

Leave it running, then open http://localhost:8080 (Airflow) and http://localhost:8088
(Superset) on your laptop as before. Unpause the DAGs, rebuild the dashboards (or
export them from your laptop: *Dashboards → select → Export*, then import on the
server).

### 8. Deploying changes

```bash
# laptop
$ git commit -am "Improve cleaning" && git push
# VM
$ git pull                # DAG and src changes are live immediately (bind mounts)
$ dc up -d --build        # only needed if Dockerfiles or compose files changed
```

## Checkpoint

- `dc ps` shows everything Up after a `sudo reboot`.
- Through the tunnel, Airflow runs every 30 minutes and the dashboard updates while
  your laptop is asleep (reconnect the tunnel to look).
- `free -h` shows memory headroom; `docker stats` shows per-container usage.

## Exercises

1. Add a nightly cron job on the VM that runs the catalog backup command from chapter
   12 and copies the archive into the `warehouse` bucket (or off the machine).
2. Set up an Airflow failure callback that sends you an e-mail or a Telegram message,
   so you know when something breaks without logging in.

Next: [14 · CDC with Kafka →](14-cdc-kafka.md)
