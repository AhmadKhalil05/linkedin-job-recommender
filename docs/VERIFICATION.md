# Integration verification — 9 December 2026

Baseline reviewed: `ab0f586dbe70aec816532b48ae6838626479a7b3` from `main`.
The branch contains the integrated workspace, follower and persisted analytics.
Machine-readable results are in [verification.json](verification.json).

## Passed

- Scala compilation with JDK 17 / Scala 2.12.18 / Spark 3.3.0, and aligned MongoDB
  driver modules 5.5.0 with Mongo Spark Connector 10.7.0.
- Actual isolated Kafka 3.7.2 KRaft broker, three partitions per test topic, and
  MongoDB 7.0.16, running the actual Scala producer and both streams.
- Valid events, quarantined invalid records, duplicate delivery, subsequent
  observations, updated descriptions and protection against older observations.
- Distinct-ID counts within overlapping windows, separately grouped replay/import
  data, and restoration of both source offsets and window state after restart.
- A half-written UTF-8 JSONL line waits for completion; Arabic survives publishing
  and processing. A producer restart publishes the next appended record.
- Spark SQL reads real MongoDB data using the connector, persists five source-scope
  snapshots, canonicalizes skill aliases and separates hourly/yearly salary groups.
- All **34 Python tests passed** with real-Mongo tests enabled. These include
  normalization, candidate selection beyond the old newest-500 cut-off, source
  scoping/pagination, source failures, all seven Streamlit pages, the complete
  questionnaire, legacy entry points, SQLite export recovery and a real background
  collector replay.
- The common launcher starts all processing applications, the watch analytics
  worker responds to a second refresh request, and managed Streamlit HTTP health
  returns `ok`. Restarting the fixture services preserves the tested results.
- Python dependency consistency, compilation, Git whitespace checks, and Compose
  YAML service/dependency/profile assertions passed.

## Fixture counts and interpretation

| Measure | Final fixture result |
| --- | ---: |
| Stored jobs | 610 |
| Published processing receipts | 10 |
| Clean-topic messages after repeat-delivery check | 10 |
| Rejected Kafka message copies | 2 |
| Window documents | 10 |
| Snapshot documents, including optional Bloom experiment | 6 |

Of the 610 job documents, 603 were inserted directly as query/analytics fixtures.
They were not claimed to have passed through Kafka. The streaming fixtures account
for seven job IDs and ten accepted observations; repeat copies are tested separately.

The deterministic Bloom membership experiment inserted 10,000 unique keys and
probed 20,000 absent keys: 200 false positives (1%) and zero false negatives.
Its timing/serialization measurements are synthetic. HashSet was faster than
Bloom in that in-memory experiment; this does not measure MongoDB lookup costs or
establish a pipeline speed-up. See the stored report for raw machine-specific data.

## Validation boundaries

These checks used isolated synthetic data, not the user's application database or
their reported 30,000+ collected records. No new LinkedIn load/scraping campaign
was run. This is not a multi-node or production throughput claim.

Docker CLI was unavailable in the test environment. Native broker/database tests
and parsed Compose assertions are distinct from testing Docker container startup
on the user's Mac. A usable browser binary was also unavailable, so pixel/browser
screenshots were not validated; Streamlit AppTest and actual HTTP startup passed.
The supplied HTML guide has separate content/JavaScript interaction checks.

## Re-run

```bash
python -m pip install -r requirements.txt
python -m pytest -q tests
```

Set `MONGODB_TEST_URI` to enable real database/UI cases; they create and remove
only uniquely named test databases. Without it, pytest reports those cases as
skipped, rather than pretending they ran. Keep your ordinary application database
configured with `MONGODB_URI` / `MONGODB_DATABASE` for the read-only smoke check:

```bash
python scripts/smoke_check.py
```
