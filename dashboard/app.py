"""MongoDB-backed job explorer and market trends dashboard."""

import html
from datetime import date, datetime, time, timedelta, timezone
import os
import re

import pandas as pd
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError, ServerSelectionTimeoutError


DEFAULT_MONGODB_URI = "mongodb://localhost:27017"
DEFAULT_MONGODB_DATABASE = "linkedin_job_recommender"
PAGE_SIZE_OPTIONS = [25, 50, 100]

st.set_page_config(
    page_title="LinkedIn Market Analytics",
    page_icon=None,
    layout="wide",
    initial_sidebar_state="expanded",
)


def apply_dashboard_styles() -> None:
    st.markdown(
        """
        <style>
        @import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Sans+Arabic:wght@400;500;600;700&family=Space+Grotesk:wght@600;700&display=swap');

        :root {
          --bg: #FFFFFF;
          --bg-subtle: #FAFAFA;
          --border: #E5E7EB;
          --ink: #111827;
          --muted: #6B7280;
        }

        html, body, [class*="css"], .stApp {
          font-family: 'IBM Plex Sans Arabic', 'Space Grotesk', -apple-system, BlinkMacSystemFont, sans-serif;
          color: var(--ink);
          background-color: var(--bg);
        }

        [data-testid="stHeader"] {
          background: rgba(255, 255, 255, 0.92);
          backdrop-filter: blur(8px);
          border-bottom: 1px solid var(--border);
        }

        [data-testid="stSidebar"] {
          background-color: var(--bg-subtle);
          border-right: 1px solid var(--border);
        }

        [data-testid="stMetric"] {
          background: #FFFFFF;
          border: 1px solid var(--border);
          border-radius: 10px;
          padding: 0.95rem 1.15rem;
        }

        [data-testid="stMetricValue"] {
          color: var(--ink);
          font-weight: 700;
        }

        [data-testid="stTabs"] [role="tablist"] {
          gap: 1.5rem;
          border-bottom: 1px solid var(--border);
        }

        [data-testid="stTabs"] button[role="tab"] {
          font-weight: 600;
          color: var(--muted);
        }

        [data-testid="stTabs"] button[role="tab"][aria-selected="true"] {
          color: var(--ink);
          border-bottom-color: var(--ink);
        }

        .dash-hero {
          direction: rtl;
          text-align: right;
          padding-bottom: 1.1rem;
          border-bottom: 1px solid var(--border);
          margin-bottom: 1.25rem;
        }

        .dash-badge {
          display: inline-block;
          padding: 0.22rem 0.65rem;
          border-radius: 999px;
          background: var(--bg-subtle);
          border: 1px solid var(--border);
          color: var(--ink);
          font-size: 0.72rem;
          font-weight: 600;
          margin-bottom: 0.5rem;
        }

        .dash-title {
          font-size: 1.55rem;
          font-weight: 700;
          color: var(--ink);
          margin: 0;
        }

        .dash-sub {
          font-size: 0.88rem;
          color: var(--muted);
          margin-top: 0.25rem;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def env_value(name: str, default: str) -> str:
    return os.getenv(name, "").strip() or default


@st.cache_resource
def get_client(uri: str) -> MongoClient:
    return MongoClient(uri, serverSelectionTimeoutMS=3000, connectTimeoutMS=3000)


def date_expression() -> dict:
    """Accept BSON dates and ISO date strings while ignoring missing/invalid values."""
    return {
        "$convert": {
            "input": "$date_posted",
            "to": "date",
            "onError": None,
            "onNull": None,
        }
    }


def date_bounds(start_day: date, end_day: date) -> tuple[datetime, datetime]:
    start = datetime.combine(start_day, time.min, tzinfo=timezone.utc)
    end_exclusive = datetime.combine(end_day + timedelta(days=1), time.min, tzinfo=timezone.utc)
    return start, end_exclusive


def build_job_filter(
    title: str,
    company: str,
    location: str,
    start: datetime,
    end_exclusive: datetime,
) -> dict:
    clauses = []
    if title.strip():
        clauses.append({"title": {"$regex": re.escape(title.strip()), "$options": "i"}})
    if company.strip():
        clauses.append({"company": {"$regex": re.escape(company.strip()), "$options": "i"}})
    if location:
        clauses.append({"location": location})
    clauses.append(
        {
            "$expr": {
                "$let": {
                    "vars": {"posted": date_expression()},
                    "in": {
                        "$and": [
                            {"$ne": ["$$posted", None]},
                            {"$gte": ["$$posted", start]},
                            {"$lt": ["$$posted", end_exclusive]},
                        ]
                    },
                }
            }
        }
    )
    return {"$and": clauses}


def trends_by_day(collection, start: datetime, end_exclusive: datetime) -> pd.DataFrame:
    pipeline = [
        {"$addFields": {"_dashboard_date": date_expression()}},
        {"$match": {"_dashboard_date": {"$gte": start, "$lt": end_exclusive}}},
        {
            "$group": {
                "_id": {"$dateTrunc": {"date": "$_dashboard_date", "unit": "day"}},
                "job_count": {"$sum": 1},
            }
        },
        {"$sort": {"_id": 1}},
    ]
    rows = list(collection.aggregate(pipeline, maxTimeMS=10000))
    if not rows:
        return pd.DataFrame(columns=["عدد الوظائف"])
    frame = pd.DataFrame(rows).rename(columns={"_id": "اليوم", "job_count": "عدد الوظائف"})
    frame["اليوم"] = pd.to_datetime(frame["اليوم"], utc=True, errors="coerce")
    return frame.dropna(subset=["اليوم"]).set_index("اليوم")[["عدد الوظائف"]]


def trends_by_location(collection, start: datetime, end_exclusive: datetime) -> pd.DataFrame:
    pipeline = [
        {"$addFields": {"_dashboard_date": date_expression()}},
        {
            "$match": {
                "_dashboard_date": {"$gte": start, "$lt": end_exclusive},
                "location": {"$type": "string", "$ne": ""},
            }
        },
        {"$group": {"_id": "$location", "job_count": {"$sum": 1}}},
        {"$sort": {"job_count": -1, "_id": 1}},
        {"$limit": 12},
    ]
    rows = list(collection.aggregate(pipeline, maxTimeMS=10000))
    if not rows:
        return pd.DataFrame(columns=["الموقع", "عدد الوظائف"])
    return pd.DataFrame(rows).rename(columns={"_id": "الموقع", "job_count": "عدد الوظائف"}).set_index("الموقع")


def load_locations(collection) -> list[str]:
    rows = collection.aggregate(
        [
            {"$match": {"location": {"$type": "string", "$ne": ""}}},
            {"$group": {"_id": "$location"}},
            {"$sort": {"_id": 1}},
            {"$limit": 300},
        ],
        maxTimeMS=10000,
    )
    return [row["_id"] for row in rows]


def render_jobs(collection, query: dict, page_size: int) -> None:
    total = collection.count_documents(query)
    st.caption(f"النتائج المطابقة: {total:,}")
    if not total:
        st.info("لا توجد وظائف تطابق عوامل البحث. جرّب تعديل الكلمات أو الفترة الزمنية.")
        return

    page_count = max(1, (total + page_size - 1) // page_size)
    page = st.number_input("الصفحة", min_value=1, max_value=page_count, value=1, step=1, key="jobs_page")
    docs = list(
        collection.find(
            query,
            {
                "_id": 0,
                "title": 1,
                "company": 1,
                "location": 1,
                "date_posted": 1,
                "job_type": 1,
                "is_remote": 1,
                "job_url": 1,
            },
        )
        .sort([("date_posted", -1)])
        .skip((int(page) - 1) * page_size)
        .limit(page_size)
    )
    if not docs:
        st.info("لا توجد نتائج في هذه الصفحة.")
        return

    columns = ["title", "company", "location", "date_posted", "job_type", "is_remote", "job_url"]
    frame = pd.DataFrame(docs)
    for column in columns:
        if column not in frame:
            frame[column] = None
    frame["date_posted"] = (
        pd.to_datetime(frame["date_posted"], utc=True, errors="coerce")
        .dt.strftime("%Y-%m-%d")
        .fillna("—")
    )
    for column in ["title", "company", "location", "job_type", "job_url"]:
        frame[column] = frame[column].map(lambda value: value if isinstance(value, str) and value.strip() else "—")

    frame = frame[columns]
    st.dataframe(
        frame,
        hide_index=True,
        use_container_width=True,
        column_config={
            "title": st.column_config.TextColumn("المسمى الوظيفي", width="large"),
            "company": "الشركة",
            "location": "الموقع",
            "date_posted": "تاريخ النشر",
            "job_type": "نوع الوظيفة",
            "is_remote": st.column_config.CheckboxColumn("عن بُعد"),
            "job_url": st.column_config.LinkColumn("الإعلان", display_text="فتح"),
        },
    )


def main() -> None:
    apply_dashboard_styles()
    uri = env_value("MONGODB_URI", DEFAULT_MONGODB_URI)
    database_name = env_value("MONGODB_DATABASE", DEFAULT_MONGODB_DATABASE)

    st.markdown(
        f"""
        <div class="dash-hero">
          <div class="dash-badge">MongoDB Live Analytics</div>
          <h1 class="dash-title">لوحة وظائف وسوق العمل</h1>
          <div class="dash-sub">بحث وتحليلات فورية من MongoDB · قاعدة البيانات: <code>{html.escape(database_name)}</code></div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    try:
        client = get_client(uri)
        database = client[database_name]
        database.command("ping")
        jobs = database["jobs"]
        market_trends = database["market_trends"]
        jobs_total = jobs.count_documents({})
        trends_total = market_trends.count_documents({})
        locations = load_locations(jobs)
    except ServerSelectionTimeoutError:
        st.error("تعذر الوصول إلى MongoDB. تأكد من تشغيل الخادم وصحة MONGODB_URI.")
        st.caption("القيمة المحلية الافتراضية: mongodb://localhost:27017")
        return
    except PyMongoError as error:
        st.error("تعذر قراءة بيانات MongoDB. تحقق من اسم قاعدة البيانات والصلاحيات والاتصال.")
        with st.expander("تفاصيل تقنية"):
            st.code(str(error))
        return

    with st.sidebar:
        st.header("عوامل البحث")
        title_filter = st.text_input("المسمى الوظيفي", placeholder="مثال: Data Engineer")
        company_filter = st.text_input("الشركة", placeholder="اسم الشركة")
        location_filter = st.selectbox("الموقع", ["كل المواقع", *locations])
        period_days = st.selectbox(
            "فترة تاريخ النشر",
            [7, 30, 90],
            index=1,
            format_func=lambda days: f"آخر {days} يومًا",
        )
        page_size = st.selectbox("عدد النتائج في الصفحة", PAGE_SIZE_OPTIONS, index=0)
        if st.button("تحديث البيانات", use_container_width=True):
            st.rerun()

    today = date.today()
    start_day = today - timedelta(days=int(period_days) - 1)
    start, end_exclusive = date_bounds(start_day, today)
    location_value = "" if location_filter == "كل المواقع" else location_filter
    job_filter = build_job_filter(title_filter, company_filter, location_value, start, end_exclusive)
    filter_signature = (title_filter.strip(), company_filter.strip(), location_value, int(period_days), int(page_size))
    if st.session_state.get("jobs_filter_signature") != filter_signature:
        st.session_state["jobs_filter_signature"] = filter_signature
        st.session_state["jobs_page"] = 1

    st.caption(f"الفترة المعروضة: {start_day.isoformat()} إلى {today.isoformat()} · حقل التاريخ: `date_posted`")
    metric_all, metric_period, metric_trends = st.columns(3)
    metric_all.metric("إجمالي الوظائف", f"{jobs_total:,}")
    try:
        matching_jobs = jobs.count_documents(job_filter)
    except PyMongoError:
        matching_jobs = None
    metric_period.metric("وظائف الفترة المطابقة", f"{matching_jobs:,}" if matching_jobs is not None else "غير متاح")
    if matching_jobs is None:
        st.warning("تعذر حساب عدد الوظائف المطابقة. راجع اتصال MongoDB وصيغة الحقول.")
    metric_trends.metric("وثائق market_trends", f"{trends_total:,}")

    trends_tab, jobs_tab = st.tabs(["اتجاهات السوق", "استكشاف الوظائف"])
    with trends_tab:
        if trends_total:
            st.info(
                "تحتوي market_trends على وثائق، لكن مخططها غير معرّف في المشروع؛ "
                "لذلك لا أفسر حقولها أو أرسمها. الرسوم التالية محسوبة من jobs."
            )
        else:
            st.info("لا توجد وثائق اتجاهات محفوظة في market_trends. تُستخرج المؤشرات التالية من jobs فقط.")

        try:
            daily = trends_by_day(jobs, start, end_exclusive)
            by_location = trends_by_location(jobs, start, end_exclusive)
            chart_left, chart_right = st.columns(2)
            with chart_left:
                st.subheader("الوظائف حسب يوم النشر")
                if daily.empty:
                    st.info("لا توجد تواريخ نشر صالحة ضمن الفترة المحددة.")
                else:
                    st.line_chart(daily, use_container_width=True)
            with chart_right:
                st.subheader("أكثر المواقع نشرًا")
                if by_location.empty:
                    st.info("لا تتوفر مواقع صالحة ضمن الفترة المحددة.")
                else:
                    st.bar_chart(by_location, use_container_width=True)
        except PyMongoError as error:
            st.warning("تعذر حساب الرسوم من مجموعة jobs. تحقق من اتصال MongoDB وصيغة التواريخ.")
            with st.expander("تفاصيل تقنية للرسوم"):
                st.code(str(error))

        st.caption("تُحوّل الرسوم الحقل date_posted إلى تاريخ، وتتجاهل القيم المفقودة أو غير الصالحة.")

    with jobs_tab:
        st.subheader("البحث في الوظائف")
        try:
            render_jobs(jobs, job_filter, int(page_size))
        except PyMongoError as error:
            st.error("تعذر تنفيذ البحث في jobs. تحقق من الاتصال أو صلاحيات القراءة.")
            with st.expander("تفاصيل تقنية للبحث"):
                st.code(str(error))

    if jobs_total == 0 and trends_total == 0:
        st.info("المجموعتان لا تحتويان بيانات بعد. تهيئة MongoDB تنشئ المجموعات والفهارس فقط؛ يلزم أن يكتب Spark أو مسار الإدخال البيانات قبل ظهور نتائج.")


if __name__ == "__main__":
    main()
