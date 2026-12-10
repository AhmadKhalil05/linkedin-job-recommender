"""Optional real-MongoDB and Streamlit tests, always using a new disposable database."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import os
import uuid

import pytest

ROOT = Path(__file__).resolve().parents[1]
URI = os.getenv("MONGODB_TEST_URI")
pytestmark = pytest.mark.skipif(not URI, reason="Set MONGODB_TEST_URI for isolated real-MongoDB UI tests")


@pytest.fixture
def workspace(monkeypatch, tmp_path):
    from pymongo import MongoClient
    import streamlit as st
    from frontend.repository import get_repository
    name = "linkedin_ui_test_" + uuid.uuid4().hex
    monkeypatch.setenv("MONGODB_URI", URI)
    monkeypatch.setenv("MONGODB_DATABASE", name)
    monkeypatch.setenv("JOBSTREAM_DATA_DIR", str(tmp_path / "collector"))
    client = MongoClient(URI, tz_aware=True)
    db = client[name]
    now = datetime.now(timezone.utc)
    db.jobs.insert_many([
        {"_id": "J1", "id": "J1", "title": "Data Engineer", "company": "Example A", "location": "Seattle, WA, USA", "description": "Python SQL Spark", "skills": "Python, SQL", "is_remote": True, "job_level": "Entry level", "job_type": "fulltime", "timestamp": now, "date_posted": now, "processed_at": now, "_ingestion_mode": "live", "job_url": "https://www.linkedin.com/jobs/view/1", "currency": "USD", "interval": "yearly", "min_amount": 90000.0, "max_amount": 120000.0},
        {"_id": "J2", "id": "J2", "title": "JavaScript Developer", "company": "Example B", "location": "Paris, France", "skills": ["Spark", "Apache Spark"], "timestamp": now, "_ingestion_mode": "replay"},
        {"_id": "J3", "id": "J3", "title": "Data Analyst", "company": "Example A", "location": "Seattle, WA, USA", "timestamp": now, "description": "SQL and Excel", "_ingestion_mode": "live"},
    ])
    db.market_trends.insert_one({"_id": "W1", "metric": "unique_jobs_observed", "location": "Seattle, WA, USA", "_ingestion_mode": "live", "window_start": now - timedelta(minutes=10), "window_end": now, "window_duration": "10 minutes", "window_slide": "5 minutes", "watermark_delay": "10 minutes", "job_count": 2, "updated_at": now})
    db.analytics_snapshots.insert_one({"_id": "market:all", "source_jobs": 3, "generated_at": now, "duration_seconds": 1.0, "top_skills": [{"label": "SQL", "job_count": 2}]})
    st.cache_data.clear()
    yield get_repository()
    client.drop_database(name)
    client.close()
    st.cache_data.clear()


def test_collection_wide_aggregates_and_quality(workspace):
    data = workspace.live_market()
    assert data["totals"]["total_jobs"] == 3
    assert data["totals"]["total_companies"] == 2
    assert data["totals"]["with_description"] == 2
    assert data["totals"]["with_skills_field"] == 2
    assert workspace.live_market("live")["totals"]["total_jobs"] == 2
    fields = {row["Field"]: row for row in workspace.quality()}
    assert fields["date_posted"]["Available"] == 1
    assert fields["description"]["Missing"] == 1
    rows, total, page = workspace.trend_page(mode="live")
    assert total == 1 and rows[0]["job_count"] == 2 and page == 1


@pytest.mark.parametrize("page", ["Recommendations", "Job Explorer", "Market Analytics", "Streaming Trends", "Data Quality", "Pipeline Monitor", "Collector"])
def test_every_workspace_page_renders_without_exceptions(workspace, page):
    from streamlit.testing.v1 import AppTest
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=20)
    app.session_state["workspace"] = page
    app.run()
    assert not app.exception, [error.message for error in app.exception]
    assert not app.error, [error.value for error in app.error]


def test_questionnaire_to_real_recommendations(workspace):
    from streamlit.testing.v1 import AppTest
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=20).run()
    button = lambda label: next(item for item in app.button if item.label == label)
    button("Get started").click().run()
    app.selectbox(key="field_choice").set_value("Computer Science")
    app.selectbox(key="role_choice").set_value("Data Engineer")
    app.selectbox(key="experience_choice").set_value("Entry level")
    app.button(key="career_continue").click().run()
    app.multiselect(key="skills_selected").set_value(["Python", "SQL"])
    app.button(key="skills_continue").click().run()
    app.selectbox(key="country_choice").set_value("United States")
    app.selectbox(key="arrangement_choice").set_value("Remote")
    button("Review profile").click().run()
    button("Find matching jobs").click().run()
    assert not app.exception, [error.message for error in app.exception]
    assert app.session_state["screen"] == "results"
    assert any("100/100 compatibility" in item.value for item in app.markdown)
    assert any("Example A" in item.value for item in app.markdown)


@pytest.mark.parametrize("entry", ["frontend/app.py", "dashboard/app.py"])
def test_previous_entry_points_use_the_integrated_workspace(workspace, entry):
    from streamlit.testing.v1 import AppTest
    app = AppTest.from_file(str(ROOT / entry), default_timeout=20).run()
    assert not app.exception, [error.message for error in app.exception]
    assert not app.error
    assert len(next(item for item in app.radio if item.label == "Workspace").options) == 7


def test_connection_error_is_visible_instead_of_fake_empty_data(monkeypatch):
    from streamlit.testing.v1 import AppTest
    import streamlit as st
    monkeypatch.setenv("MONGODB_URI", "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=10")
    monkeypatch.setenv("MONGODB_DATABASE", "linkedin_ui_unavailable_test")
    st.cache_data.clear()
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=15)
    app.session_state["workspace"] = "Market Analytics"
    app.run()
    assert not app.exception
    assert app.error and "Could not read MongoDB" in app.error[0].value
