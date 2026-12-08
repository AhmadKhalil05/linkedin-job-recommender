# linkedin-job-recommender

LinkedIn job searches are flooded with reposts, duplicates, and irrelevant roles—and hours of scrolling causes serious burnout. Traditional scrapers create heavy compute and storage overhead. Built a scalable real-time pipeline for smart job deduplication and personalized recommendations instead.

## 🏗️ System Architecture

![System Architecture](arch.gif)

/opt/anaconda3/bin/streamlit run scraper/app.py

## Local development

This repository uses one consistent local toolchain:

- JDK 17
- Python 3.13
- Scala 2.12.18 and Spark 3.3.0 through sbt
- Kafka broker 3.7.2 (Docker KRaft) with the Spark-compatible Kafka client 2.8.1

The globally installed Spark 4.1/Scala 2.13 distribution is not binary-compatible
with this project. Run the Scala project through sbt.

```bash
export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"

java -version
sbt -java-home "$JAVA_HOME" "show scalaVersion"
```

### Kafka Broker Setup

Start the local Kafka broker (KRaft mode, no ZooKeeper) and create the `raw-jobs` and `clean-jobs` topics automatically:

```bash
docker compose up -d
```

Verify the broker and topics:

```bash
docker exec linkedin-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
```

Stream scraped records from `scraper/data/events.jsonl` into `raw-jobs`:

```bash
sbt -java-home "$JAVA_HOME" "runMain com.linkedin.recommender.kafkaProducer.SimpleKafkaProducer"
```

Inspect published messages in `raw-jobs`:

```bash
docker exec linkedin-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic raw-jobs \
  --from-beginning \
  --max-messages 5
```

Stop the Kafka broker when done (use `-v` to also clear topic data):

```bash
docker compose down
```

Create the Python environment once, then run the dashboard from it:

```bash
/opt/anaconda3/bin/python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m streamlit run scraper/app.py
```

run the frontend
```bash
python -m streamlit run frontend/app.py
```

### MongoDB Market Dashboard

The MongoDB-backed job explorer and market charts are a separate app from the
SQLite-backed collection dashboard. From the repository root, configure the
connection in the current PowerShell session and start it with:

```powershell
$env:MONGODB_URI = "mongodb://localhost:27017"
$env:MONGODB_DATABASE = "linkedin_job_recommender"
python -m pip install -r requirements.txt
python -m streamlit run dashboard/app.py
```

`MONGODB_URI` defaults to `mongodb://localhost:27017` and
`MONGODB_DATABASE` defaults to `linkedin_job_recommender`. The dashboard reads
`jobs` and `market_trends`. Since the project does not define the
`market_trends` document schema, its contents are counted but not interpreted;
the daily publication and location charts are derived from `jobs.date_posted`
and `jobs.location`.
