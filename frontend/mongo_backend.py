"""MongoDB job repository and profile-based ranking for the frontend."""

from datetime import date, datetime
import os
import re

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from models import Job, Profile, RecommendationFilters


DEFAULT_MONGODB_URI = "mongodb://localhost:27017"
DEFAULT_MONGODB_DATABASE = "linkedin_job_recommender"

KNOWN_SKILLS = [
    "Python",
    "SQL",
    "Java",
    "Scala",
    "Go",
    "JavaScript",
    "TypeScript",
    "React",
    "Apache Spark",
    "Spark",
    "Kafka",
    "MongoDB",
    "PostgreSQL",
    "Docker",
    "Kubernetes",
    "AWS",
    "Machine Learning",
    "Data Analysis",
    "Fullstack",
    "Backend",
    "Frontend",
]


def _env_value(name: str, default: str) -> str:
    return os.getenv(name, "").strip() or default


def get_mongo_config() -> tuple[str, str]:
    return (
        _env_value("MONGODB_URI", DEFAULT_MONGODB_URI),
        _env_value("MONGODB_DATABASE", DEFAULT_MONGODB_DATABASE),
    )


def _format_date(value: object) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        text = value.strip()
        if len(text) >= 10:
            return text[:10]
        return text
    return ""


def _infer_work_arrangement(doc: dict) -> str | None:
    wfh = str(doc.get("work_from_home_type") or "").strip().casefold()
    if "remote" in wfh:
        return "Remote"
    if "hybrid" in wfh:
        return "Hybrid"
    if "on-site" in wfh or "onsite" in wfh:
        return "On-site"

    title_loc = f"{doc.get('title') or ''} {doc.get('location') or ''}".casefold()
    if "hybrid" in title_loc:
        return "Hybrid"
    if doc.get("is_remote") is True or "remote" in title_loc:
        return "Remote"
    if doc.get("is_remote") is False:
        return "On-site"
    return None


def _infer_experience_level(doc: dict) -> str | None:
    raw_level = str(doc.get("job_level") or "").strip().casefold()
    title = str(doc.get("title") or "").casefold()
    combined = f"{raw_level} {title}"

    if any(tok in combined for tok in ("intern", "student")):
        return "Student / No professional experience"
    if any(tok in combined for tok in ("senior", "staff", "principal", "lead", " iii", " iv")):
        return "Senior"
    if any(tok in combined for tok in ("mid-level", "mid level", " ii")):
        return "Mid-level"
    if any(tok in combined for tok in ("entry", "junior", "early career", "asc", "associate", "graduate")):
        return "Entry level"
    return None


def _extract_skills(doc: dict) -> list[str]:
    raw_skills = doc.get("skills")
    parsed: list[str] = []
    if isinstance(raw_skills, list):
        parsed = [str(s).strip() for s in raw_skills if str(s).strip()]
    elif isinstance(raw_skills, str) and raw_skills.strip():
        parsed = [part.strip() for part in raw_skills.split(",") if part.strip()]

    if parsed:
        return parsed

    haystack = f"{doc.get('title') or ''} {doc.get('description') or ''}"
    found: list[str] = []
    for skill in KNOWN_SKILLS:
        pattern = r"(?<![A-Za-z0-9])" + re.escape(skill) + r"(?![A-Za-z0-9])"
        if re.search(pattern, haystack, flags=re.IGNORECASE):
            found.append(skill)
    return found


def normalize_mongo_job(doc: dict) -> Job:
    job_id = str(doc.get("id") or doc.get("_id") or "")
    title = str(doc.get("title") or "").strip() or "Untitled Role"
    company = str(doc.get("company") or "").strip() or "Company not specified"
    location = str(doc.get("location") or doc.get("target_location") or "").strip() or "Location not specified"
    description = doc.get("description")
    if description is not None:
        description = str(description).strip() or None

    job_type_raw = doc.get("job_type")
    job_type = str(job_type_raw).strip() if job_type_raw else ""

    return {
        "id": job_id,
        "title": title,
        "company": company,
        "location": location,
        "work_arrangement": _infer_work_arrangement(doc),
        "experience_level": _infer_experience_level(doc),
        "job_type": job_type,
        "date_posted": _format_date(doc.get("date_posted") or doc.get("timestamp")),
        "skills": _extract_skills(doc),
        "description": description,
        "job_url": str(doc.get("job_url") or "").strip(),
    }


def fetch_jobs_from_mongo(limit: int = 500) -> list[Job]:
    """Fetch normalized jobs from MongoDB's `jobs` collection."""
    uri, database_name = get_mongo_config()
    client = MongoClient(uri, serverSelectionTimeoutMS=3000, connectTimeoutMS=3000)
    try:
        database = client[database_name]
        database.command("ping")
        cursor = (
            database["jobs"]
            .find(
                {},
                {
                    "_id": 1,
                    "id": 1,
                    "title": 1,
                    "company": 1,
                    "location": 1,
                    "target_location": 1,
                    "date_posted": 1,
                    "timestamp": 1,
                    "is_remote": 1,
                    "work_from_home_type": 1,
                    "job_level": 1,
                    "job_type": 1,
                    "skills": 1,
                    "description": 1,
                    "job_url": 1,
                    "search_keyword": 1,
                },
            )
            .sort([("date_posted", -1), ("processed_at", -1)])
            .limit(limit)
        )
        return [normalize_mongo_job(doc) for doc in cursor]
    finally:
        client.close()


def filter_mongo_jobs(jobs: list[Job], filters: RecommendationFilters, location_filter: str = "Any location") -> list[Job]:
    query = filters.get("query", "").strip().casefold()
    arrangement = filters.get("work_arrangement", "Any")
    experience = filters.get("experience_level", "Any")
    job_type = filters.get("job_type", "Any")
    loc_needle = "" if location_filter == "Any location" else location_filter.strip().casefold()

    result: list[Job] = []
    for job in jobs:
        if query:
            hay = f"{job.get('title', '')} {job.get('company', '')} {' '.join(job.get('skills') or [])}".casefold()
            if query not in hay:
                continue
        if loc_needle and loc_needle not in (job.get("location") or "").casefold():
            continue
        if arrangement == "Not specified" and job.get("work_arrangement") is not None:
            continue
        if arrangement not in ("Any", "Not specified") and job.get("work_arrangement") != arrangement:
            continue
        if experience == "Not specified" and job.get("experience_level") is not None:
            continue
        if experience not in ("Any", "Not specified") and job.get("experience_level") != experience:
            continue
        if job_type == "Not specified" and job.get("job_type"):
            continue
        if job_type not in ("Any", "Not specified") and job.get("job_type") != job_type:
            continue
        result.append(job)
    return result
