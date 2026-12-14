"""Views sharing the same MongoDB repository and the local collector control API."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import math
import socket
import sys

from bson import json_util
import pandas as pd
import streamlit as st
from pymongo.errors import PyMongoError

from frontend.components import (
    LIVE_REFRESH_SECONDS, live_fragment, render_job_details, render_kpi_row, render_live_status,
)
from frontend.job_data import parse_datetime, safe_url
from frontend.repository import get_repository

ROOT = Path(__file__).resolve().parents[1]


# Shared across sessions, so many open tabs still cost one aggregation per refresh.
@st.cache_data(ttl=LIVE_REFRESH_SECONDS)
def market_data(mode):
    return get_repository().live_market(mode)


@st.cache_data(ttl=LIVE_REFRESH_SECONDS)
def quality_data(mode):
    return get_repository().quality(mode)


def utc_label(value):
    stamp = parse_datetime(value)
    return stamp.strftime("%Y-%m-%d %H:%M:%S UTC") if stamp else "Not available"


def render_chart(rows, name="Category", label="_id"):
    if not rows:
        st.info("No values are available for this view yet.")
        return
    frame = pd.DataFrame(rows).rename(columns={label: name, "job_count": "Jobs"})
    if name in frame and "Jobs" in frame:
        st.bar_chart(frame.set_index(name)[["Jobs"]], height=290, color="#0a66c2")
    st.dataframe(frame, hide_index=True, use_container_width=True)


def download_records(rows, name, key):
    payload = "\n".join(json_util.dumps(row, ensure_ascii=False) for row in rows)
    st.download_button("Download displayed records (JSONL)", payload.encode(), name + ".jsonl", "application/x-ndjson", key=key)


def render_explorer(mode):
    st.subheader("Job Explorer")
    st.caption("Search the complete jobs collection. Filters apply as you change them and new jobs appear automatically; publication dates are never replaced by observation dates.")
    one, two, three = st.columns(3)
    query = one.text_input("Title, company, skill or description")
    location = two.text_input("Location contains")
    company = three.text_input("Company contains")
    four, five, six = st.columns(3)
    days = four.selectbox("Publication period", [0, 7, 30, 90], format_func=lambda n: "All dates" if n == 0 else f"Past {n} days")
    description = five.selectbox("Description", ["Any", "Available", "Missing"])
    sort = six.selectbox("Order", ["Recently observed", "Recently posted"])
    mongo_query = get_repository().job_query(mode=mode, search=query, location=location, company=company, days=days, description=description)
    explorer_results(mongo_query, sort)


@live_fragment
def explorer_results(mongo_query, sort):
    size_col, page_col = st.columns(2)
    size = size_col.selectbox("Rows per page", [25, 50, 100], key="explorer_size")
    page = page_col.number_input("Page", min_value=1, step=1, value=1, key="explorer_page")
    jobs, total, actual_page = get_repository().jobs_page(mongo_query, page, size, sort)
    render_live_status(f"{total:,} matched jobs · page {actual_page:,} of {max(1, math.ceil(total / size)):,}")
    if not jobs:
        st.info("No jobs match these filters. Jobs without a publication date only appear when All dates is selected.")
        return
    columns = ["title", "company", "location", "date_posted", "work_arrangement", "experience_level", "job_type", "ingestion_mode", "job_url"]
    frame = pd.DataFrame(jobs)[columns]
    st.dataframe(frame, hide_index=True, use_container_width=True, column_config={"job_url": st.column_config.LinkColumn("Posting", display_text="Open posting")})
    st.download_button("Download this page (CSV)", frame.to_csv(index=False).encode("utf-8-sig"), "jobs_page.csv", "text/csv", on_click="ignore")
    # Options are job IDs, so the inspected job stays selected when new arrivals shift the page.
    by_id = {job["id"]: job for job in jobs}
    selected = st.selectbox("Inspect a job", list(by_id), format_func=lambda i: f"{by_id[i]['title']} · {by_id[i]['company']}", key="explorer_inspect")
    job = by_id[selected]
    with st.container(border=True):
        st.subheader(job["title"])
        url = safe_url(job.get("job_url"))
        if url:
            st.link_button("Open posting", url)
        render_job_details(job)


def request_analytics():
    from pipeline import Manager
    try:
        result = Manager().start_service("analytics", watch=True)
        st.success(result)
    except (OSError, ValueError, RuntimeError) as error:
        st.error(str(error))


def render_market(mode):
    st.subheader("Market Analytics")
    st.caption("Current collection statistics and persisted Spark SQL results are shown separately. Counts describe stored job IDs, not new vacancies confirmed by the source.")
    live, batch = st.tabs(["Current MongoDB overview", "Spark SQL snapshot"])
    with live:
        market_overview(mode)
    with batch:
        market_snapshot(mode)


@live_fragment
def market_overview(mode):
    data = market_data(mode)
    totals = data["totals"]
    total = totals.get("total_jobs", 0)
    render_live_status()
    render_kpi_row([("Stored jobs", f"{total:,}"), ("Companies", f"{totals.get('total_companies', 0):,}"), ("With descriptions", f"{totals.get('with_description', 0):,}"), ("Salary supplied", f"{totals.get('with_salary', 0):,}")])
    st.caption("MongoDB aggregation over every job in the selected source scope. Category labels use trimmed, case-insensitive grouping; city spellings are not geocoded.")
    if data["daily"]:
        st.markdown("#### Jobs by publication day")
        daily = pd.DataFrame(data["daily"]).rename(columns={"_id": "Date", "job_count": "Jobs"})
        st.line_chart(daily.set_index("Date")[["Jobs"]], color="#0a66c2")
        st.caption("Last 90 available publication dates. This is a snapshot of stored listings, not an event ingestion rate.")
    company, location = st.columns(2)
    with company:
        st.markdown("#### Companies with the most stored jobs")
        render_chart(data["companies"], "Company")
    with location:
        st.markdown("#### Locations")
        render_chart(data["locations"], "Location")
    titles, sources = st.columns(2)
    with titles:
        st.markdown("#### Job titles")
        render_chart(data["titles"], "Title")
    with sources:
        st.markdown("#### Observation sources")
        render_chart(data["sources"], "Source")


@live_fragment
def market_snapshot(mode):
    snapshot = get_repository().snapshot(mode)
    if not snapshot:
        st.info("Market insights are being prepared. They appear here automatically after the next analytics run.")
        return
    render_live_status(f"computed by Spark SQL at {utc_label(snapshot.get('generated_at'))}")
    st.caption(f"{snapshot.get('source_jobs', 0):,} source jobs · {snapshot.get('duration_seconds', 0):.1f}s. A new result replaces this one as soon as the batch worker saves it.")
    choices = {"Skills": "top_skills", "Job types": "job_types", "Experience levels": "experience_levels", "Work arrangements": "work_arrangements", "Job titles": "top_titles", "Companies": "top_companies", "Locations": "top_locations", "Publication dates": "daily_postings"}
    selected = st.selectbox("Spark SQL analysis", list(choices), key="snapshot_view")
    render_chart(snapshot.get(choices[selected], []), selected, label="label")
    if selected == "Skills":
        st.caption("Distinct job IDs per skill. Source skills are used when present; otherwise the shared dictionary finds terms in title/description. This is keyword evidence, not a verified list of all requirements.")
    st.markdown("#### Salary information")
    salary = snapshot.get("salary_groups", [])
    if salary:
        st.dataframe(salary, hide_index=True, use_container_width=True)
        st.caption("Salary bounds are grouped by currency and pay period. Currencies and hourly/yearly amounts are never combined into a single average. Missing currency/period groups remain explicit.")
    else:
        st.info("The source did not provide usable salary bounds in this scope.")


def render_trends(mode):
    st.subheader("Streaming Trends")
    st.caption("Stream 2 output: unique job IDs observed per window, location and ingestion mode. These are observations, not first-ever job creations.")
    left, middle, right = st.columns(3)
    location = left.text_input("Location contains", key="trend_location")
    days = middle.selectbox("Observation history", [0, 1, 7, 30], format_func=lambda n: "All event times" if n == 0 else f"Past {n} days")
    page = right.number_input("Trend page", min_value=1, value=1, step=1)
    after = datetime.now(timezone.utc) - timedelta(days=days) if days else None

    @live_fragment
    def results():
        rows, total, actual = get_repository().trend_page(mode, location, after, page)
        titles = get_repository().top_titles(mode, location, after)
        render_live_status(f"{total:,} window documents · page {actual:,}")
        st.markdown("#### Most repeated job titles")
        render_chart(titles, "Title")
        st.caption("Stored listings per title, filtered by the location and history above. Counted from the jobs collection, not from the streaming windows.")
        if not rows:
            st.info("No matching windows yet. All event times includes historical records published from the JSONL archive.")
            return
        st.warning("Sliding windows overlap. Do not sum their counts to report a total number of jobs. Different window configurations and source modes are separate series.")
        frame = pd.DataFrame(rows)
        frame["window_start"] = pd.to_datetime(frame["window_start"], utc=True, errors="coerce")
        dimensions = [field for field in ["location", "_ingestion_mode", "window_duration", "window_slide", "watermark_delay"] if field in frame]
        frame["Series"] = frame[dimensions].fillna("unknown").astype(str).agg(" · ".join, axis=1)
        chart = frame.pivot_table(index="window_start", columns="Series", values="job_count", aggfunc="max").sort_index()
        st.line_chart(chart, height=320)
        st.caption("Chart covers the displayed page of windows. Use the location/history filters and pagination to inspect other windows; no counts are added across overlapping series.")
        display = [c for c in ["window_start", "window_end", "location", "_ingestion_mode", "job_count", "metric", "window_duration", "window_slide", "watermark_delay", "updated_at"] if c in frame]
        st.dataframe(frame[display], hide_index=True, use_container_width=True)
        st.caption("Update-mode windows can change until finalized by event-time progress. Calendar time alone does not advance the watermark.")
    results()


@live_fragment
def render_quality(mode):
    st.subheader("Data Quality")
    st.caption("Coverage of the actual stored fields across the whole selected collection. Inferred skills do not turn a missing source skills field into a complete one.")
    rows = quality_data(mode)
    render_live_status()
    st.dataframe(rows, hide_index=True, use_container_width=True, column_config={"Coverage (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.1f%%")})
    st.bar_chart(pd.DataFrame(rows).set_index("Field")[["Available", "Missing"]], stack=False, height=350)
    st.info("Missing descriptions may come from disabled detail fetching or source failures. Missing salary, experience or posting dates stay unknown; the UI does not invent them.")
    st.markdown("#### Bloom filter evaluation")
    benchmark = get_repository().db["analytics_snapshots"].find_one({"_id": "bloom-benchmark"})
    if benchmark:
        st.caption("Synthetic membership experiment · " + utc_label(benchmark.get("generated_at")))
        render_kpi_row([("False positives", str(benchmark.get("false_positives", 0))), ("Observed false-positive rate", f"{100 * benchmark.get('observed_false_positive_rate', 0):.2f}%"), ("False negatives", str(benchmark.get("false_negatives", 0)))])
        st.json(json.loads(json_util.dumps(benchmark)))
        st.caption("Serialization sizes are not heap usage. An in-memory HashSet baseline does not measure MongoDB lookup costs or end-to-end throughput.")
    else:
        st.caption("Run the optional, reproducible membership experiment to populate this panel:")
        st.code("sbt 'runMain com.linkedin.recommender.analytics.BloomBenchmark'", language="bash")
    st.markdown("#### Rejected raw records")
    st.caption("These are rejected Kafka message copies, identified by topic/partition/offset. Their counts are operational and are not filtered by the job source selector.")
    rejected = list(get_repository().db["rejected_events"].find({}).sort("rejected_at", -1).limit(50))
    if rejected:
        st.dataframe([{key: str(row.get(key, "")) for key in ["reason", "topic", "partition", "offset", "rejected_at"]} for row in rejected], hide_index=True, use_container_width=True)
        with st.expander("Inspect rejected payloads"):
            st.json(json.loads(json_util.dumps(rejected)))
        download_records(rejected, "rejected_records", "rejected_json")
    else:
        st.caption("No rejected records have been stored by this version of Stream 1.")


def render_pipeline():
    from pipeline import Manager
    st.subheader("Pipeline Monitor")
    st.caption("Operational metrics use all ingestion sources. MongoDB and Kafka remain independent services; process controls apply to programs started by this local launcher.")
    manager = Manager()
    start, stop, refresh = st.columns(3)
    if start.button("Start processing", type="primary", use_container_width=True):
        try:
            st.success(manager.start_processing())
        except (OSError, RuntimeError, ValueError) as error:
            st.error(str(error))
    if stop.button("Stop managed processing", use_container_width=True):
        st.info(manager.stop_processing())
    if refresh.button("Refresh Spark SQL", use_container_width=True):
        request_analytics()
    st.caption("Processing starts both streams, the JSONL follower and the analytics worker. Collection is started separately from Collector. Stopping processing preserves the databases, Kafka data and checkpoints.")

    @st.fragment(run_every=LIVE_REFRESH_SECONDS)
    def metrics():
        states = manager.status()
        if states:
            st.dataframe(states, hide_index=True, use_container_width=True)
        try:
            repo = get_repository()
            repo.ping()
            data = repo.pipeline_status()
        except PyMongoError:
            st.error("MongoDB is unavailable. Stream metrics cannot be read; this is not a zero-job result.")
            return
        render_kpi_row([("Job records", f"{data['jobs']:,}"), ("Completed event receipts", f"{data['events_published']:,}"), ("Pending receipts", f"{data['events_pending']:,}"), ("Window documents", f"{data['trend_documents']:,}")])
        st.caption(f"Rejected message copies: {data['rejected_records']:,}. Event receipts, job IDs and window groups count different things.")
        for report in data["streams"]:
            with st.container(border=True):
                st.markdown("#### " + str(report.get("_id", "Spark stream")))
                stamp = parse_datetime(report.get("reported_at"))
                age = (datetime.now(timezone.utc) - stamp).total_seconds() if stamp else None
                st.caption(f"Last report: {utc_label(stamp)} · reported state: {report.get('status', 'unknown')}")
                if age is None or age > 90:
                    st.warning("No fresh progress report. Check the managed process status and logs before assuming this stream is running.")
                progress = report.get("progress") or {}
                st.dataframe([{
                    "Batch": progress.get("batchId"), "Input rows": progress.get("numInputRows"),
                    "Input rows/s": progress.get("inputRowsPerSecond"), "Processed rows/s": progress.get("processedRowsPerSecond"),
                    "Batch duration (ms)": progress.get("durationMs", {}).get("triggerExecution"),
                    "Watermark": progress.get("eventTime", {}).get("watermark"),
                }], hide_index=True, use_container_width=True)
                with st.expander("Offsets, state and full progress"):
                    st.json(json.loads(json_util.dumps(progress)))
                if report.get("error"):
                    st.error(str(report["error"]))
        if not data["streams"]:
            st.info("No progress reports yet. Start the updated streams to enable query metrics.")
        if data["latest_job"]:
            st.caption("Latest stored job processing time: " + utc_label(data["latest_job"].get("processed_at")))
    metrics()

    @st.fragment(run_every=LIVE_REFRESH_SECONDS)
    def logs():
        with st.expander("Managed process logs"):
            name = st.selectbox("Process", list(manager.commands()), key="log_process")
            st.code(manager.log_tail(name), language="text")
    logs()


@st.cache_resource
def collector_store(path):
    scraper_path = str(ROOT / "scraper")
    if scraper_path not in sys.path:
        sys.path.insert(0, scraper_path)
    from collector import prepare_store
    return prepare_store(path)


def render_collector():
    scraper_path = str(ROOT / "scraper")
    if scraper_path not in sys.path:
        sys.path.insert(0, scraper_path)
    from collector import get_config, get_data_dir, start_collector, status, stop_collector, validate_config
    store = collector_store(str(get_data_dir()))
    current = status(store)
    config = get_config(store)
    st.subheader("Collector")
    st.caption("Control the collector on this computer. Live collection polls LinkedIn; replay uses a local file and is labeled separately. Source throttling is independent of Kafka/Spark capacity.")
    with st.form("integrated_collector_settings"):
        source = st.selectbox("Collection source", ["live", "replay"], index=0 if config["mode"] == "live" else 1, disabled=current["alive"])
        left, right = st.columns(2)
        keywords = left.text_area("Keywords, one per line", "\n".join(config["keywords"]), disabled=current["alive"])
        locations = right.text_area("Locations, one per line", "\n".join(config["locations"]), disabled=current["alive"])
        a, b, c = st.columns(3)
        size = a.number_input("Jobs per query (maximum 10)", 1, 10, min(10, config["batch_size"]), disabled=current["alive"])
        pause = b.number_input("Pause after a query (seconds)", 10, 86400, config["interval_seconds"], disabled=current["alive"])
        hours = c.selectbox("Publication age (hours)", [24, 72, 168, 720], index=[24, 72, 168, 720].index(config["hours_old"]) if config["hours_old"] in [24, 72, 168, 720] else 2, disabled=current["alive"])
        descriptions = st.checkbox("Fetch full descriptions (extra source requests)", value=config["fetch_description"], disabled=current["alive"])
        pages = st.number_input("Pages per query cycle", 1, 40, config["pages_per_query"], disabled=current["alive"])
        replay_path = st.text_input("Replay JSONL path", config["replay_path"], disabled=current["alive"])
        rate = st.number_input("Replay events per second", 1, 5000, config["replay_rate"], disabled=current["alive"])
        repeat = st.checkbox("Repeat replay dataset", config["replay_repeat"], disabled=current["alive"])
        if st.form_submit_button("Save collection settings", disabled=current["alive"]):
            try:
                candidate = validate_config({**config, "mode": source, "keywords": keywords.splitlines(), "locations": locations.splitlines(), "batch_size": size, "interval_seconds": pause, "hours_old": hours, "fetch_description": descriptions, "pages_per_query": pages, "replay_path": replay_path, "replay_rate": rate, "replay_repeat": repeat})
                store.set_meta("config", candidate)
                st.success("Settings saved.")
            except (ValueError, TypeError) as error:
                st.error(str(error))
    start, stop = st.columns(2)
    if start.button("Start collector", type="primary", disabled=current["alive"], use_container_width=True):
        try:
            start_collector(store)
            st.rerun()
        except (ValueError, OSError) as error:
            st.error(str(error))
    if stop.button("Stop collector", disabled=not current["alive"], use_container_width=True):
        stop_collector(store)
        st.rerun()

    @st.fragment(run_every=3)
    def activity():
        state, totals = status(store), store.stats()
        if bool(state["alive"]) != bool(current["alive"]):
            st.rerun(scope="app")
        st.write(f"Status: **{state['status']}** · {state.get('message', '')}")
        if state.get("next_run_at"):
            next_run = datetime.fromtimestamp(state["next_run_at"], tz=timezone.utc)
            remaining = max(0, int((next_run - datetime.now(timezone.utc)).total_seconds()))
            st.caption(f"Next allowed query: {utc_label(next_run)} · {remaining:,}s remaining. Source Retry-After may extend the configured pause.")
        render_kpi_row([("Collected job IDs", f"{totals['unique_jobs']:,}"), ("Events", f"{totals['events']:,}"), ("Repeat observations", f"{totals['duplicates']:,}"), ("Missing descriptions", f"{totals['missing_descriptions']:,}")])
        st.caption("These are collector SQLite totals. They may differ from downstream MongoDB while the publisher or streams catch up.")
        batches = store.recent("batches", 60)
        if batches:
            frame = pd.DataFrame(batches[::-1])
            frame["at"] = pd.to_datetime(frame["at"], utc=True)
            st.line_chart(frame.set_index("at")[["received", "new_jobs"]])
        observations = store.get_meta("live_rate_observations", [])
        recent = [row for row in observations if row.get("started_at", 0) >= datetime.now(timezone.utc).timestamp() - 3600]
        calls = sum(row.get("http_calls") or 0 for row in recent)
        limited = sum(row.get("http_429") or 0 for row in recent)
        st.caption(f"Past hour, measured HTTP calls: {calls:,} · HTTP 429 responses: {limited:,}. Missing measurements are not counted as successful calls.")
        logs = store.recent("logs", 50)
        if logs:
            st.dataframe(logs, hide_index=True, use_container_width=True)
        st.caption("JSONL outbox: " + str(store.events_path))
    activity()


def render_workspace(name, mode=None):
    try:
        if name == "Job Explorer":
            render_explorer(mode)
        elif name == "Market Analytics":
            render_market(mode)
        elif name == "Streaming Trends":
            render_trends(mode)
        elif name == "Data Quality":
            render_quality(mode)
        elif name == "Pipeline Monitor":
            render_pipeline()
        else:
            render_collector()
    except PyMongoError:
        st.error("Could not read MongoDB. Check the database connection and refresh. Empty charts are not substituted for connection errors.")
