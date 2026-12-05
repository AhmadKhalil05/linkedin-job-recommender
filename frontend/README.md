# LinkedIn Job Recommender frontend prototype

This standalone Streamlit prototype uses fictional local jobs and
`st.session_state`. It does not connect to MongoDB, Kafka, Spark, SQLite, JobSpy,
or any external service.

## Run locally

From the repository root:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r frontend/requirements.txt
python -m streamlit run frontend/app.py
```

The project already uses Streamlit `1.67.0`; this frontend pins the same version.

## Flow

Welcome → three questionnaire steps → profile review → recommended jobs.
Answers and filters remain in Streamlit session state for the active browser
session. Back navigation and editing preserve the saved profile.

## Mock data contract and backend adapter

`frontend/models.py` defines `Profile` and normalized `Job` records. The local
records are in `frontend/mock_data.py`. The UI calls
`get_recommendations(profile, filters)` in that module; replace that function
with a backend adapter when recommendation services are ready, keeping the
returned `Job` fields stable. The demo uses deterministic role and skill
overlap ranking and does not calculate match percentages.

All company names and `example.com` job links are fictional demo content.
