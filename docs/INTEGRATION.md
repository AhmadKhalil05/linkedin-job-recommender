# Integrated workspace and pipeline contracts

## What is connected

The root `app.py` is the user-facing Streamlit entry point. `frontend/app.py`
owns the profile flow and navigation; `frontend/views.py` contains the shared
analytics and operator views. `dashboard/data_app.py` is the separate
operator-facing entry point for collection, pipeline monitoring and quality.
`frontend/repository.py` is the shared MongoDB access layer, while
`frontend/job_data.py` normalizes source values and calculates explainable
scores. The former dashboard entry point opens the same user workspace.

| Boundary | Contract |
| --- | --- |
| Collector → outbox | SQLite commits observations; `events.jsonl` exports one UTF-8 JSON event per newline |
| Outbox → raw topic | Producer preserves the JSON/event ID, uses job ID as Kafka key and commits a byte cursor only after acknowledgements |
| Raw topic → Stream 1 | Explicit schema, identity/title/time validation and Kafka metadata retained for rejected-record inspection |
| Stream 1 → jobs | `_id` is job identity; nonempty values merge with protection against older observations |
| Stream 1 → stream_events | Exact processing receipt per event/mode/clean-topic context; published state follows a Kafka acknowledgement |
| Stream 1 → clean topic | Accepted observations, including later observations of an existing job |
| Clean topic → Stream 2 | Distinct job IDs per location, ingestion mode and event-time window |
| Stream 2 → market_trends | Stable window/configuration identity, replacement upsert of the current count |
| jobs → Spark SQL | Mongo Spark Connector read, shared skill vocabulary and bounded aggregate results persisted to snapshots |
| Spark applications → pipeline_status | Best-effort operational reports, never an offset checkpoint or deduplication authority |

## Collections

| Collection | Key / meaning | UI use |
| --- | --- | --- |
| jobs | `_id = job ID`; current merged observation | Recommendations, search, current market and coverage |
| stream_events | Hash of processing context and event identity | Completed/pending receipts |
| market_trends | Hash of metric, source, window configuration, mode, location and bounds | Actual streaming window chart/table |
| analytics_snapshots | `market:all`, `market:live`, `market:replay`, `market:import`, `market:unknown` | Spark SQL analyses for each source scope |
| analytics_snapshots | `bloom-benchmark` (optional) | Reproducible synthetic membership experiment |
| pipeline_status | `raw-job-stream`, `trend-stream`, `batch-analytics` | Progress, rates, duration, state, errors and timestamps |
| rejected_events | Kafka topic/partition/offset identity | Raw payload and rejection reason; retries upsert the same copy |

`MongoInit` prepares all six collections and the indexes used by the pipeline.
Preserve the existing `jobs`, Kafka volumes and checkpoints when installing the
change. No import of the application database is required for the UI.

## What each count means

- Collector events: locally recorded observations, including repeated job IDs.
- Stored jobs: current job documents, globally keyed by job ID.
- Completed receipts: event deliveries whose processing/publication was recorded.
- Window count: distinct job IDs observed in one location/mode/window group.
- SQL skill count: distinct stored job IDs containing that skill evidence.
- Market daily count: stored listings grouped by source publication date.

The stored job's source is the mode of its current merged observation, not a
separate history for every source. Live/replay/import window groups are separate,
but the streaming query has one event-time watermark. An unusually new event in
one mode can therefore affect lateness handling for another mode.

## Recommendation policy

MongoDB applies role/skill relevance, source, text and selected country conditions
before reading at most 5,000 candidates. Normalization and additional UI filters
then run over that bounded set. Candidate coverage is displayed; this is not a
claim to rank unseen records. Explorer queries paginate across all stored jobs.

| Score factor | Maximum | Rule |
| --- | --- | --- |
| Role | 35 | Exact normalized title 35, title containing target 28, a shared non-generic role token 18 |
| Skills | 40 | Rounded `40 × matched skill count / job skill count` after alias normalization |
| Work arrangement | 10 | Matching preference, or the user selected Any |
| Experience | 10 | Matching inferred/source level; a missing job level does not match a supplied level |
| Location | 5 | Country aliases and optional city preference match, or no location restriction |

Results require role or skill evidence; neutral preferences cannot recommend an
unrelated job. Scores describe this rule set, not hiring probability. The field
of study organizes the profile/role selection; it does not add an undocumented
score bonus. City preference contributes to location scoring; the strict location
filter selects a country. Use Explorer's location text filter for a strict city
search.

`resources/skill_catalog.json` is shared with Scala analytics. Source skills are
used if present; otherwise dictionary matches are extracted from title and
description. Aliases such as Spark / Apache Spark / PySpark become one skill.
Custom source skills remain available, but dictionary inference cannot discover
every skill. Skills coverage measures the original source field, separately from
inferred evidence. Missing dates, pay, experience and arrangements remain unknown.

## Analytics and refresh behavior

Stream 2 defaults to a ten-minute window sliding every five minutes, a ten-minute
watermark delay and a ten-second trigger. One observation can contribute to two
overlapping windows. Counts are not first-ever vacancies; do not sum overlapping
windows as a global total. Its event time comes from observation timestamp, with
the existing Kafka-time fallback when necessary, rather than `date_posted`.

Market Analytics separates whole-collection MongoDB aggregates from saved Spark
SQL output. The batch worker materializes one connector input per run, writes
atomic per-scope snapshot documents and checks for changed job count/latest
`processed_at` after the configured interval (300 seconds by default). Manual
refresh requests force a run. Direct manual database edits without changing
count/`processed_at` can require that refresh. This is not a multi-collection
transactional point-in-time snapshot.

Salary averages group by currency and pay period, with available lower/upper
bounds averaged independently. Hourly and annual amounts are never combined.
Inconsistent lower/upper bounds are excluded from salary averages. Location
labels are trimmed/case-grouped, not geocoded. Work-mode and experience categories
may be inferred from words and must not be presented as verified source truth.

Trends/monitoring refresh every ten seconds while the browser session is open;
collector activity refreshes every three seconds. Market/quality Mongo aggregates
have a fifteen-second cache. Refresh data clears that cache; it does not start a
scrape or recompute SQL. Recommendation candidates and Explorer read on page runs.

## Recovery boundaries

The three checkpoints have different owners:

1. SQLite export state tracks committed bytes/sequence in the JSONL outbox.
2. The producer cursor tracks acknowledged bytes, file identity and an anchor,
   scoped to a file/broker/topic. Incomplete live lines are left for the next poll.
3. Each Spark query has its own checkpoint; Stream 2 also restores window state.

Keep these files. The launcher never deletes them. JSONL rotation/truncation can
cause a replay from byte zero; event IDs are preserved. Do not edit/rebuild an
outbox concurrently with publishing. Kafka idempotent publishing protects retries
within a producer session; it is not permanent deduplication across restarts.

The exact event ledger is the durable authority. Bloom is an executor-local cache
and a positive result is checked exactly. MongoDB jobs writes, clean-topic writes
and receipt updates are not one transaction. A crash after Kafka ack but before
the receipt update can cause another clean-topic copy. `collect_set(id)` protects
the current distinct-ID/window metric in its retained window state; it does not
make all future metrics or the whole system exactly-once. Concurrent independent
copies of Stream 1 are not a supported ownership strategy.

Rejected records are quarantined by Kafka copy identity; they are not silently
counted as valid jobs. Their UI count is operational across sources. Progress
reports are best effort; a stale report is not proof that a process is alive.

## Demonstration sequence

1. Start existing MongoDB, Kafka and processing; verify Pipeline Monitor reports
   fresh query progress. Inspect `python scripts/smoke_check.py` if needed.
2. In Explorer, open one real job. Explain job ID, event ID, observation time,
   publication date, source and missing fields.
3. Complete the three-step profile. Open a recommendation's factors and source
   record, then show how a strict filter changes the result.
4. Show current MongoDB market charts and the dated Spark SQL snapshot separately.
   Inspect skill evidence and pay groups without mixing currency/pay periods.
5. Show actual windows, their ten/five-minute configuration and overlapping
   intervals. Explain why these are different documents from job details.
6. Re-send a finite sample with the same event IDs. Kafka offsets increase;
   completed receipts prevent routine re-publication from Stream 1. Inspect the
   corresponding logs; don't reset checkpoints to manufacture the demonstration.
7. Show quality/rejections and the Bloom experiment. Explain false positives,
   exact verification and why the timings do not prove a production speed-up.
8. Stop managed processing and Collector, keeping stored results/checkpoints.

## Verification and limits

The implementation was exercised with isolated MongoDB 7, Kafka 3.7.2 and actual
Scala processes, synthetic events, duplicate delivery, updates, older
observations, partial UTF-8 outbox lines and process/checkpoint restarts. Python
tests include actual MongoDB aggregates and all Streamlit pages through AppTest.
The verification report records the final results and fixture counts.

This does not constitute a new scrape of the user's LinkedIn data, a load test of
their 30,000+ records, or validation on their Mac. The cloud Docker CLI was not
available; Compose YAML/dependency checks are separate from the actual native
broker/database integration run. The local interface has no authentication and
manages local processes; deploy it only after adding the required access controls.

`content_hash`, explicit JOB_CREATED/JOB_UPDATED/JOB_OBSERVED classification,
LSH, login/accounts and multi-node deployment remain future work. They are not
required to honestly demonstrate the current rule-based recommendations,
deduplication policy, SQL reports and streaming analytics.
