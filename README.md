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
- Kafka broker 3.4.x with the Spark-compatible Kafka client 2.8.1

The globally installed Spark 4.1/Scala 2.13 distribution is not binary-compatible
with this project. Run the Scala project through sbt.

```bash
export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"

java -version
sbt -java-home "$JAVA_HOME" "show scalaVersion"
```

Create the Python environment once, then run the dashboard from it:

```bash
/opt/anaconda3/bin/python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m streamlit run scraper/app.py
```
