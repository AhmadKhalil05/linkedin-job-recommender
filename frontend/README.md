# Integrated Streamlit workspace

Run `python -m streamlit run app.py` from the repository root, or use
`python pipeline.py start` to start processing and the UI together.

This interface reads the real MongoDB database through `repository.py`. It does
not substitute fictional jobs when the database is empty or unavailable.

The three onboarding steps cover career background, skills and work preferences.
Results show the source record, missing values, score factors and posting links.
Data views update in place every 10 seconds (`LIVE_REFRESH_SECONDS` in
`components.py`), so new jobs appear without a browser refresh. Jobs that
arrive after a result set was opened are marked "New".
The user-facing app owns recommendations, job browsing and market views. The
operator-facing Collector, Pipeline Monitor and Data Quality pages are exposed
by `dashboard/data_app.py`. See the root README for setup and semantics.

`job_data.py` contains normalization and rule-based scoring without Streamlit or
MongoDB dependencies. `resources/skill_catalog.json` is shared with Spark SQL.
The database query applies relevance/location/source conditions before a bounded
candidate scan; the UI reports the cap and candidate coverage. Explorer filters
and pagination operate in MongoDB across the full collection.

Environment variables are read from the process environment. `.env.example` is
documentation, not an automatically loaded file. Profile answers live in the
current Streamlit session; accounts, saved profiles and authentication are not
implemented. Keep process controls on the local development interface.
