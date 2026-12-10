# LinkedIn Job Recommender

A local job-data pipeline with continuous collection, Kafka transport, two Spark
Structured Streaming applications, MongoDB storage and two focused English
Streamlit interfaces. Recommendations use transparent role/skill/preference
rules.

## Run the integrated workspace

Use JDK 17, Python 3.13 and sbt 1.9.9. Scala 2.12.18, Spark 3.3.0 and the
connector versions are defined in `build.sbt`; a separate global Spark install
is not used by the launcher.

From the repository root on macOS:

```bash
export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
source .venv/bin/activate
python -m pip install -r requirements.txt

# Keep your existing MongoDB running. Start Kafka and its topics:
docker compose up -d kafka kafka-init

# Compile once and launch Stream 1, Stream 2, the JSONL follower,
# the analytics worker, and Streamlit:
python scripts/pipeline.py start
```

Open <http://localhost:8501>. Collection is controlled separately from the
**Collector** workspace; starting processing can ingest the existing outbox
without making new LinkedIn requests.

For a new Python environment, first run `python3 -m venv .venv`. If you need
MongoDB supplied by Docker as well, use `python scripts/pipeline.py start
--infrastructure`. It starts the optional local Mongo service only when the
default local database is unavailable. It does not replace a configured external
database.

To open the UI without starting processing:

```bash
python -m streamlit run app.py
```

The operator-facing Data Console is a separate UI:

```bash
python -m streamlit run dashboard/data_app.py
```

`data_app.py` at the repository root remains a compatibility entry point.
`frontend/app.py` and `dashboard/app.py` remain compatible entry points to the
user-facing workspace. Collector controls live in the Data Console; the
collector implementation itself is under `scraper/`.

## Streamlit interfaces

| Interface | Pages | Purpose |
| --- | --- | --- |
| User Workspace (`app.py`) | Recommendations, Job Explorer, Market Analytics, Streaming Trends | Job discovery, recommendations and market exploration |
| Data Console (`dashboard/data_app.py`) | Data Quality, Pipeline Monitor, Collector | Collection controls, pipeline health and data-quality operations |

## Pipeline and storage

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

The UI reads `jobs`, `market_trends`, `analytics_snapshots`, `rejected_events`
and best-effort query reports in `pipeline_status`. Collector controls use its
local SQLite API. Kafka and MongoDB are independent services, not components
inside the Spark engine.

## Configuration and stopping

Defaults match the existing local database `linkedin_job_recommender`, Kafka
`localhost:9092`, and topics `raw-jobs` / `clean-jobs`. `.env.example` documents
the environment variables. It is **not automatically loaded**; export overrides
in the same terminal before starting the launcher/UI.

```bash
python scripts/pipeline.py status
python scripts/smoke_check.py
python scripts/pipeline.py analytics
python scripts/pipeline.py stop
```

Stop the Collector from its page as well; it is an independently managed worker.
Stopping processing keeps Kafka/MongoDB data, SQLite and checkpoints. Avoid
running a second manual copy of either stream alongside the managed copy.

The launcher uses token-tagged process groups and affects only processes it
started. Logs are in `runtime/logs`; stream and producer checkpoints are in
`checkpoints`. Initial compilation exports a classpath, so four sbt parent
processes are not left running. Default Spark application heap is 768 MiB per
application; adjust `PIPELINE_SPARK_MEMORY` for your machine.

## Manual Scala actions

```bash
sbt 'runMain com.linkedin.recommender.mongo.MongoInit'
sbt 'runMain com.linkedin.recommender.kafkaConsumer.RawJobStream'
sbt 'runMain com.linkedin.recommender.analytics.TrendStream'
sbt 'runMain com.linkedin.recommender.analytics.JobAnalytics'
sbt 'runMain com.linkedin.recommender.analytics.BloomBenchmark'
```

For the original repeat-delivery experiment (finite, starts at the first line):

```bash
sbt 'runMain com.linkedin.recommender.kafkaProducer.SimpleKafkaProducer scraper/data/events.jsonl 10 50'
```

For continuous tailing with an acknowledged byte cursor:

```bash
sbt 'runMain com.linkedin.recommender.kafkaProducer.SimpleKafkaProducer scraper/data/events.jsonl 0 0 --follow --checkpoint checkpoints/producer-cursor.json'
```

Each JSONL record must be complete and newline terminated in follow mode. Treat
the outbox as append-only while publishing. Restart with the same cursor after
an error; replayed event IDs remain detectable downstream. Finite runs without
`--checkpoint` intentionally do not persist a publishing cursor.

## Verification

```bash
python -m pip install -r requirements.txt
python -m pytest -q tests
```

For real MongoDB queries and Streamlit AppTest checks, set `MONGODB_TEST_URI`
before running pytest. These tests create and remove only their own uniquely
named test databases. They do not use or delete the configured application
database.

See [integration details](docs/INTEGRATION.md) for collection contracts, score
semantics, operational boundaries and a demonstration sequence.
The [verification report](docs/VERIFICATION.md) distinguishes real integration
checks from fixture counts and checks that could not be run here.

## Interpretation

- The source is polled using JobSpy. UI refresh does not cause a new scrape.
- Repeated delivery is identified by event identity; the latest job record is
  keyed by job ID. New observations of the same job remain distinct events.
- Bloom is a local cache with exact MongoDB receipt checks, not the sole authority.
- MongoDB writes and Kafka publishing are not one atomic transaction. This is
  not an end-to-end exactly-once claim.
- Stream 2 counts distinct job IDs **observed** per location/source/window;
  overlapping windows must not be summed as a total of new jobs.
- Skill/experience/work-mode inference and compatibility scores are explicit
  rules, not verified source truth, an LSH model, or a probability of hiring.
- The Docker Kafka setup is one broker, three partitions per topic and replication
  factor one. A local demonstration is not evidence of multi-node availability.
