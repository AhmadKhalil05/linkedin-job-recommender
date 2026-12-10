# LinkedIn Job Recommender

A local job-data pipeline with continuous collection, Kafka transport, two Spark Structured Streaming applications, MongoDB storage, and two focused Streamlit interfaces. Recommendations use transparent role/skill/preference rules.

## Prerequisites & Initial Setup

Use **JDK 17**, **Python 3.13**, **sbt 1.9.9+** (Scala 2.12.18, Spark 3.3.0, and connectors are managed in [build.sbt](build.sbt)), and **Docker**.

From the repository root on macOS:

```bash
# 1. Create and activate the Python environment
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

# 2. Configure environment variables (copy from .env.example if .env does not exist)
cp -n .env.example .env
```

> **Important:** There are **no hardcoded fallbacks** in Scala or Python. Every terminal must load `.env` (`source .env`) and have JDK 17 + `.venv` active before running a component.

Use this helper snippet at the top of **each terminal** you open:

```bash
export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
source .venv/bin/activate
set -a && source .env && set +a
```

---

## Running Each Responsibility in Separate Terminals

Open one terminal per responsibility so you can watch logs and control each part independently.

### Terminal 1 — Infrastructure (Kafka & MongoDB)

Start Kafka and create the `raw-jobs` and `clean-jobs` topics:

```bash
docker compose up -d kafka kafka-init
```

If you are not running a local MongoDB instance already, start the Docker MongoDB profile as well:

```bash
docker compose --profile local-db up -d mongo
```

Initialize MongoDB indexes (safe to run multiple times):

```bash
sbt 'runMain com.linkedin.recommender.mongo.MongoInit'
```

### Terminal 2 — Collector (Job Scraper / Dataset Replay)

Writes scraped or replayed job events to `JOBSTREAM_DATA_DIR/events.jsonl` (configured via `JOBSTREAM_DATA_DIR` in `.env`):

```bash
python scraper/collector.py start
```

Check collector status or stop it:

```bash
python scraper/collector.py status
python scraper/collector.py stop
```

*(You can also start/stop/configure the collector from the **Collector** tab in the Data Console UI.)*

### Terminal 3 — Kafka Producer (JSONL Follower)

Tails `JOBSTREAM_EVENTS_PATH` and publishes new lines to `KAFKA_RAW_TOPIC` while persisting byte offsets to `STREAM_CHECKPOINT_ROOT/producer-cursor.json`:

```bash
sbt 'runMain com.linkedin.recommender.kafkaProducer.SimpleKafkaProducer scraper/data/events.jsonl 0 0 --follow --checkpoint checkpoints/producer-cursor.json'
```

For a finite repeat-delivery test (first 10 lines, 50 ms delay, no saved cursor):

```bash
sbt 'runMain com.linkedin.recommender.kafkaProducer.SimpleKafkaProducer scraper/data/events.jsonl 10 50'
```

### Terminal 4 — Stream 1 (`RawJobStream`)

Reads `KAFKA_RAW_TOPIC`, validates/normalizes events, deduplicates via `stream_events`, upserts into MongoDB `jobs`, routes invalid records to `rejected_events`, and publishes clean records to `KAFKA_CLEAN_TOPIC`:

```bash
sbt 'runMain com.linkedin.recommender.kafkaConsumer.RawJobStream'
```

### Terminal 5 — Stream 2 (`TrendStream`)

Reads `KAFKA_CLEAN_TOPIC` and writes windowed distinct-job counts per location/mode to MongoDB `market_trends`:

```bash
sbt 'runMain com.linkedin.recommender.analytics.TrendStream'
```

### Terminal 6 — Batch Analytics (`JobAnalytics`)

Computes market snapshots from MongoDB `jobs` into `analytics_snapshots`. Run continuously with `--watch` (refreshes on `ANALYTICS_TRIGGER_FILE` or when `jobs` changes):

```bash
sbt 'runMain com.linkedin.recommender.analytics.JobAnalytics --watch'
```

Or run once and exit:

```bash
sbt 'runMain com.linkedin.recommender.analytics.JobAnalytics'
```

### Terminal 7 — User Workspace UI (`app.py`)

Job discovery, recommendations, market analytics, and streaming trends (<http://127.0.0.1:8501>):

```bash
python -m streamlit run app.py --server.address="$STREAMLIT_SERVER_ADDRESS" --server.port="$STREAMLIT_SERVER_PORT"
```

### Terminal 8 — Operator Data Console UI (`dashboard/data_app.py`)

Data quality, pipeline monitor, and collector controls (use a second port such as `8502` when running alongside `app.py`):

```bash
python -m streamlit run dashboard/data_app.py --server.address="$STREAMLIT_SERVER_ADDRESS" --server.port=8502
```

> Compatibility entry points: [data_app.py](data_app.py) (Data Console), [frontend/app.py](frontend/app.py), and [dashboard/app.py](dashboard/app.py) (User Workspace).

---

## Runnable JAR (Alternative to `sbt runMain`)

All Scala/Spark components share one entry point, `com.linkedin.recommender.Main`. Build the fat JAR once (with JDK 17):

```bash
sbt assembly   # -> target/scala-2.12/linkedin-srs.jar
```

Run any component by subcommand (with `.env` loaded):

```bash
# macOS / Linux
JAR="java --add-exports=java.base/sun.nio.ch=ALL-UNNAMED -jar target/scala-2.12/linkedin-srs.jar"
$JAR init                                   # MongoInit
$JAR producer scraper/data/events.jsonl 0 0 --follow --checkpoint checkpoints/producer-cursor.json
$JAR raw                                    # Stream 1 (RawJobStream)
$JAR trends                                 # Stream 2 (TrendStream)
$JAR analytics --watch                      # JobAnalytics
$JAR benchmark                              # BloomBenchmark
```

On Windows PowerShell:

```powershell
& "$env:JAVA_HOME\bin\java.exe" --add-exports=java.base/sun.nio.ch=ALL-UNNAMED -jar target/scala-2.12/linkedin-srs.jar init
```

Run it with no arguments to list the commands. Note that the JAR covers the JVM/Spark/Kafka/MongoDB components only; the Python collector (`scraper/collector.py`) and Streamlit UIs (`app.py`, `dashboard/data_app.py`) run with Python.

---

## Single-Command Launcher (`pipeline.py`)

`pipeline.py` (works on both macOS/Linux and Windows) manages Stream 1 (`raw`), Stream 2 (`trends`), the Kafka `producer`, batch `analytics`, the User Workspace `ui` (`8501`), and the Operator Data `console` (`8502`) from one terminal. When `target/scala-2.12/linkedin-srs.jar` is present and up to date, it runs the JAR directly via `java -jar` instead of `sbt runMain`.

macOS / Linux:

```bash
set -a && source .env && set +a
python pipeline.py start            # assumes MongoDB & Kafka are already up
python pipeline.py start --infrastructure  # also starts Docker Kafka (+ Mongo if needed)
```

Windows PowerShell:

```powershell
Get-Content .env | ForEach-Object { if ($_ -match '^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$') { [Environment]::SetEnvironmentVariable($matches[1], $matches[2], 'Process') } }
$env:JAVA_HOME = "C:\Program Files\Java\jdk-17.0.12"
.\.venv\Scripts\python.exe pipeline.py start
```

Management commands:

```bash
python pipeline.py status
python pipeline.py health
python pipeline.py analytics        # request an analytics refresh
python pipeline.py stop
```

Logs are written to `PIPELINE_RUNTIME_DIR/logs` (`runtime/logs` by default in `.env`). Avoid running a manual `sbt runMain` stream alongside the launcher-managed copy.

---

## Environment Variables (`.env`)

`.env.example` lists all required variables. `.env` is **not** loaded automatically by Python or Scala—always `source .env` in your shell.

| Variable | Default in `.env.example` | Used By |
| --- | --- | --- |
| `MONGODB_URI` | `mongodb://localhost:27017` | Scala storage/streams, UI, `pipeline.py` |
| `MONGODB_DATABASE` | `linkedin_job_recommender` | Scala storage/streams, UI |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Producer, Stream 1, Stream 2, `pipeline.py` |
| `KAFKA_RAW_TOPIC` | `raw-jobs` | Producer, Stream 1 |
| `KAFKA_CLEAN_TOPIC` | `clean-jobs` | Stream 1, Stream 2 |
| `SPARK_MASTER` | `local[2]` | Spark session (`Spark.scala`) |
| `SPARK_DRIVER_HOST` | `127.0.0.1` | Spark session (`Spark.scala`) |
| `SPARK_DRIVER_BIND_ADDRESS` | `127.0.0.1` | Spark session (`Spark.scala`) |
| `STREAM_CHECKPOINT_ROOT` | `checkpoints` | Stream 1, Stream 2, Producer cursor, `pipeline.py` |
| `JOBSTREAM_DATA_DIR` | `scraper/data` | Python Collector |
| `JOBSTREAM_EVENTS_PATH` | `scraper/data/events.jsonl` | Producer, `pipeline.py` |
| `PIPELINE_RUNTIME_DIR` | `runtime` | `pipeline.py` |
| `ANALYTICS_TRIGGER_FILE` | `runtime/analytics.request` | `JobAnalytics`, `pipeline.py` |
| `PIPELINE_SPARK_MEMORY` | `768m` | `pipeline.py` JVM heap per Spark job |
| `STREAMLIT_SERVER_ADDRESS` | `127.0.0.1` | `pipeline.py`, Streamlit UI |
| `STREAMLIT_SERVER_PORT` | `8501` | `pipeline.py`, Streamlit UI |

---

## Pipeline & Architecture

```mermaid
flowchart TD
    A["Python collector / SQLite"] --> B["events.jsonl"]
    B --> C["Scala JSONL follower"]
    C --> D["Kafka raw-jobs"]
    D --> E["Spark Stream 1"]
    E --> F["MongoDB jobs"]
    E <--> G["MongoDB stream_events"]
    E --> H["Kafka clean-jobs"]
    E --> I["MongoDB rejected_events"]
    H --> J["Spark Stream 2"]
    J --> K["MongoDB market_trends"]
    F --> L["Spark SQL batch"]
    L --> M["MongoDB analytics_snapshots"]
```

| Interface | Pages | Purpose |
| --- | --- | --- |
| User Workspace (`app.py`) | Recommendations, Job Explorer, Market Analytics, Streaming Trends | Job discovery, recommendations, and market exploration |
| Data Console (`dashboard/data_app.py`) | Data Quality, Pipeline Monitor, Collector | Collection controls, pipeline health, and data-quality operations |

### Other Manual Scala Utilities

```bash
sbt 'runMain com.linkedin.recommender.analytics.BloomBenchmark'
```

---

## Verification

```bash
python -m pytest -q tests
```

For real MongoDB queries and Streamlit AppTest checks, set `MONGODB_TEST_URI` before running `pytest`. These tests create and drop only their own uniquely named temporary databases.

See [docs/INTEGRATION.md](docs/INTEGRATION.md) for collection contracts, score semantics, and operational boundaries, and [docs/VERIFICATION.md](docs/VERIFICATION.md) for verification details.

## Operational Notes

- The collector polls LinkedIn using JobSpy; refreshing the Streamlit UI does not trigger a scrape.
- Repeated delivery is detected by event ID; the latest job record is keyed by job ID.
- Bloom filtering is a local cache backed by exact MongoDB receipt checks, not the sole authority.
- MongoDB writes and Kafka publishing are not one atomic transaction (at-least-once semantics, not end-to-end exactly-once).
- Stream 2 counts distinct job IDs **observed** per location/source/window; overlapping windows must not be summed as total new jobs.
- Docker Kafka runs a single broker with 3 partitions per topic and replication factor 1 (for local demonstration only).
