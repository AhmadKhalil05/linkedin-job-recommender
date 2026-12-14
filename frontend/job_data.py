"""Normalization and explainable ranking, independent of Streamlit and MongoDB."""

from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
import html
import json
import re

CATALOG = json.loads((Path(__file__).resolve().parents[1] / "resources/skill_catalog.json").read_text())
ALIASES = {alias.casefold(): canonical for canonical, aliases in CATALOG.items() for alias in [canonical, *aliases]}
COUNTRY_ALIASES = {
    "United States": ["United States", "United States of America", "USA", "U.S.A.", "US"],
    "United Kingdom": ["United Kingdom", "UK", "Great Britain", "England", "Scotland", "Wales", "Northern Ireland"],
    "Germany": ["Germany", "Deutschland"],
    "Netherlands": ["Netherlands", "The Netherlands", "Nederland"],
}
EXPERIENCE_ORDER = {"Student / No professional experience": 0, "Entry level": 1, "Mid-level": 2, "Senior": 3}


def clean_text(value) -> str:
    return str(value).strip() if value is not None else ""


def skill_pattern(skill: str) -> str:
    return r"(?<![A-Za-z0-9])" + re.escape(skill) + r"(?![A-Za-z0-9])"


def canonical_skill(skill: str) -> str:
    text = clean_text(skill)
    return ALIASES.get(text.casefold(), text)


def split_values(value) -> list[str]:
    values = value if isinstance(value, list) else re.split(r"[,;|]", clean_text(value))
    return [clean_text(item) for item in values if clean_text(item)]


def extract_skills(doc: dict) -> tuple[list[str], str]:
    declared = split_values(doc.get("skills"))
    if declared:
        found, source = declared, "Source skills field"
    else:
        text = html.unescape(re.sub(r"<[^>]*>", " ", f"{doc.get('title') or ''} {doc.get('description') or ''}"))
        found = [canonical for canonical, aliases in CATALOG.items()
                 if any(re.search(skill_pattern(alias), text, re.I) for alias in aliases)]
        source = "Dictionary matches in title/description" if found else "Not available"
    unique = {canonical_skill(skill).casefold(): canonical_skill(skill) for skill in found}
    return sorted(unique.values(), key=str.casefold), source


def parse_datetime(value) -> datetime | None:
    try:
        if isinstance(value, datetime):
            result = value
        elif isinstance(value, date):
            result = datetime.combine(value, datetime.min.time())
        elif value:
            result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        else:
            return None
        return result.replace(tzinfo=timezone.utc) if result.tzinfo is None else result.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        return None


def safe_url(value) -> str:
    text = clean_text(value)
    try:
        parsed = urlsplit(text)
        return text if parsed.scheme in {"https", "http"} and parsed.hostname and not parsed.username and not parsed.password else ""
    except ValueError:
        return ""


def infer_arrangement(doc: dict) -> str | None:
    text = f"{doc.get('work_from_home_type') or ''} {doc.get('title') or ''} {doc.get('location') or ''}".casefold()
    if re.search(r"\bhybrid\b", text):
        return "Hybrid"
    if re.search(r"\bremote\b", text) or doc.get("is_remote") is True:
        return "Remote"
    if re.search(r"\bon[\s-]?site\b", text) or doc.get("is_remote") is False:
        return "On-site"
    return None


def infer_experience(doc: dict) -> str | None:
    text = f"{doc.get('job_level') or ''} {doc.get('title') or ''}".casefold()
    for pattern, label in [
        (r"\b(intern(?:ship)?|student|trainee)\b", "Student / No professional experience"),
        (r"\b(senior|sr\.?|staff|principal|lead|director|manager|iii|iv)\b", "Senior"),
        (r"\b(mid[\s-]?level|intermediate|ii)\b", "Mid-level"),
        (r"\b(entry[\s-]?level|junior|jr\.?|early career|associate|graduate)\b", "Entry level"),
    ]:
        if re.search(pattern, text):
            return label
    return None


def normalize_types(value) -> list[str]:
    labels = {"fulltime": "Full-time", "parttime": "Part-time", "contract": "Contract",
              "internship": "Internship", "intern": "Internship", "temporary": "Temporary", "perdiem": "Per diem"}
    return list(dict.fromkeys(labels.get(re.sub(r"[\s_-]", "", item.casefold()), item) for item in split_values(value)))


def normalize_job(doc: dict) -> dict:
    skills, skill_source = extract_skills(doc)
    posted = parse_datetime(doc.get("date_posted"))
    observed = parse_datetime(doc.get("timestamp"))
    return {
        "id": clean_text(doc.get("id") or doc.get("_id")),
        "title": clean_text(doc.get("title")) or "Untitled role",
        "company": clean_text(doc.get("company")) or "Company not specified",
        "location": clean_text(doc.get("location") or doc.get("target_location")) or "Location not specified",
        "work_arrangement": infer_arrangement(doc),
        "experience_level": infer_experience(doc),
        "job_type": ", ".join(normalize_types(doc.get("job_type"))),
        "job_types": normalize_types(doc.get("job_type")),
        "date_posted": posted.date().isoformat() if posted else "",
        "observed_at": observed.isoformat() if observed else "",
        "skills": skills, "skills_source": skill_source,
        "description": clean_text(doc.get("description")) or None,
        "job_url": safe_url(doc.get("job_url")),
        "job_url_direct": safe_url(doc.get("job_url_direct")),
        "salary_min": doc.get("min_amount"), "salary_max": doc.get("max_amount"),
        "currency": clean_text(doc.get("currency")), "salary_interval": clean_text(doc.get("interval")),
        "ingestion_mode": clean_text(doc.get("_ingestion_mode")) or "unknown",
        "raw": doc,
    }


def country_pattern(country: str) -> str:
    """Match the country as the final comma-separated part, so "New South Wales, Australia" is not Wales."""
    aliases = "|".join(re.escape(alias) for alias in COUNTRY_ALIASES.get(country, [country]))
    return r"(?:^|,)\s*(?:" + aliases + r")\s*$"


def place_matches(location: str, country: str = "Any location", city: str = "") -> bool:
    if city.strip() and city.strip().casefold() not in location.casefold():
        return False
    return country == "Any location" or not country or bool(re.search(country_pattern(country), location, re.I))


def score_breakdown(profile: dict, job: dict) -> dict[str, int]:
    target = clean_text(profile.get("target_role")).casefold()
    title = clean_text(job.get("title")).casefold()
    tokens = lambda text: set(re.findall(r"[a-z0-9+#]+", text)) - {"senior", "junior", "engineer", "developer", "manager", "and", "the", "of"}
    role = 35 if target and target == title else 28 if target and target in title else 18 if tokens(target) & tokens(title) else 0
    user_skills = {canonical_skill(s).casefold() for s in profile.get("skills", []) if clean_text(s)}
    job_skills = {canonical_skill(s).casefold() for s in job.get("skills", []) if clean_text(s)}
    skills = round(40 * len(user_skills & job_skills) / len(job_skills)) if job_skills and user_skills else 0
    preference = profile.get("work_preference", "Any")
    arrangement = 10 if preference == "Any" or preference == job.get("work_arrangement") else 0
    experience = 10 if not profile.get("experience_level") or profile.get("experience_level") == job.get("experience_level") else 0
    location = 5 if place_matches(job.get("location", ""), profile.get("country", "Any location"), profile.get("city", "")) else 0
    return {"Role": role, "Skills": skills, "Work arrangement": arrangement, "Experience": experience, "Location": location}


def compute_match_score(profile: dict, job: dict) -> int:
    return sum(score_breakdown(profile, job).values())


def matching_reasons(profile: dict, job: dict) -> list[str]:
    points = score_breakdown(profile, job)
    reasons = ["Related to your target role"] if points["Role"] else []
    wanted = {canonical_skill(s).casefold() for s in profile.get("skills", [])}
    overlap = [s for s in job.get("skills", []) if canonical_skill(s).casefold() in wanted]
    if overlap:
        reasons.append("Matched skills: " + ", ".join(overlap[:5]))
    if points["Location"] and profile.get("country", "Any location") != "Any location":
        reasons.append("Matches preferred location")
    if points["Experience"] and profile.get("experience_level"):
        reasons.append("Matches experience level")
    if points["Work arrangement"] and profile.get("work_preference", "Any") != "Any":
        reasons.append("Matches work preference")
    return reasons


def filter_jobs(jobs: list[dict], filters: dict, location_filter: str = "Any location") -> list[dict]:
    result = []
    for job in jobs:
        query = clean_text(filters.get("query")).casefold()
        if query and query not in f"{job['title']} {job['company']} {' '.join(job['skills'])}".casefold():
            continue
        if not place_matches(job["location"], location_filter):
            continue
        if any(filters.get(key, "Any") not in ("Any", "Not specified") and job.get(key) != filters[key]
               for key in ("work_arrangement", "experience_level")):
            continue
        if any(filters.get(key) == "Not specified" and job.get(key) for key in ("work_arrangement", "experience_level")):
            continue
        wanted = filters.get("job_type", "Any")
        if wanted == "Not specified" and job.get("job_types"):
            continue
        if wanted not in ("Any", "Not specified") and wanted not in job.get("job_types", []):
            continue
        result.append(job)
    return result
