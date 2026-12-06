"""Fictional local job records and deterministic demo recommendation logic."""

from datetime import date

from models import Job, Profile, RecommendationFilters


MOCK_JOBS: list[Job] = [
    {
        "id": "demo-001",
        "title": "Data Engineer",
        "company": "Fablewave Systems",
        "location": "New York, United States",
        "work_arrangement": "Hybrid",
        "experience_level": "Entry level",
        "job_type": "Full-time",
        "date_posted": "2026-11-28",
        "skills": ["Python", "SQL", "Apache Spark", "Kafka"],
        "description": "Build reliable data pipelines, improve warehouse quality, and work with product teams to make trusted datasets available across the company.",
        "job_url": "https://jobs.example.com/fablewave/data-engineer",
        "role_family": "Data Engineering",
    },
    {
        "id": "demo-002",
        "title": "Junior Data Platform Engineer",
        "company": "Cedar Lantern Labs",
        "location": "Remote, United States",
        "work_arrangement": "Remote",
        "experience_level": "Entry level",
        "job_type": "Full-time",
        "date_posted": "2026-11-25",
        "skills": ["Python", "SQL", "Docker", "Git"],
        "description": "Support a small platform team building ingestion tools and documented datasets. The role includes pairing, code review, and a structured onboarding plan.",
        "job_url": "https://jobs.example.com/cedar-lantern/junior-data-platform",
        "role_family": "Data Engineering",
    },
    {
        "id": "demo-003",
        "title": "Senior Analytics Engineer",
        "company": "Quiet Harbor Data",
        "location": "Boston, United States",
        "work_arrangement": "On-site",
        "experience_level": "Senior",
        "job_type": "Full-time",
        "date_posted": "2026-11-22",
        "skills": ["SQL", "Python", "Data Analysis", "Git"],
        "description": "Own analytics models and partner with operations teams to turn business questions into maintained, well-tested data products.",
        "job_url": "https://jobs.example.com/quiet-harbor/senior-analytics-engineer",
        "role_family": "Data Engineering",
    },
    {
        "id": "demo-004",
        "title": "Machine Learning Engineer",
        "company": "Mosaic Current AI",
        "location": "Toronto, Canada",
        "work_arrangement": "Hybrid",
        "experience_level": "Mid-level",
        "job_type": "Full-time",
        "date_posted": "2026-11-30",
        "skills": ["Python", "Machine Learning", "SQL", "Docker"],
        "description": "Develop model serving features and evaluation workflows with research and product partners. The team values careful experiments and maintainable systems.",
        "job_url": "https://jobs.example.com/mosaic-current/ml-engineer",
        "role_family": "Machine Learning",
    },
    {
        "id": "demo-005",
        "title": "Applied ML Engineer",
        "company": "Ternary Orchard",
        "location": "Remote, United Kingdom",
        "work_arrangement": "Remote",
        "experience_level": "Entry level",
        "job_type": "Full-time",
        "date_posted": "2026-11-19",
        "skills": ["Python", "Machine Learning", "Git"],
        "description": None,
        "job_url": "https://jobs.example.com/ternary-orchard/applied-ml-engineer",
        "role_family": "Machine Learning",
    },
    {
        "id": "demo-006",
        "title": "Data Analyst",
        "company": "Bluefern Metrics",
        "location": "London, United Kingdom",
        "work_arrangement": "On-site",
        "experience_level": "Entry level",
        "job_type": "Full-time",
        "date_posted": "2026-11-27",
        "skills": ["SQL", "Data Analysis", "Python"],
        "description": "Prepare clear analyses and dashboards for a growing customer operations group. You will work with a mentor to validate data and communicate findings.",
        "job_url": "https://jobs.example.com/bluefern/data-analyst",
        "role_family": "Analytics",
    },
    {
        "id": "demo-007",
        "title": "Product Data Analyst",
        "company": "Paper Kite Software",
        "location": "Remote, Canada",
        "work_arrangement": "Remote",
        "experience_level": "Mid-level",
        "job_type": "Contract",
        "date_posted": "2026-11-20",
        "skills": ["SQL", "Data Analysis", "PostgreSQL"],
        "description": "Explore product usage patterns, define reliable metrics, and share concise insights with design and engineering.",
        "job_url": "https://jobs.example.com/paper-kite/product-data-analyst",
        "role_family": "Analytics",
    },
    {
        "id": "demo-008",
        "title": "Backend Developer",
        "company": "Copper Finch Works",
        "location": "Berlin, Germany",
        "work_arrangement": "Hybrid",
        "experience_level": "Mid-level",
        "job_type": "Full-time",
        "date_posted": "2026-11-26",
        "skills": ["Java", "PostgreSQL", "Docker", "Git"],
        "description": "Design and maintain APIs for internal workflow products, with a focus on clear service boundaries and reliable database access.",
        "job_url": "https://jobs.example.com/copper-finch/backend-developer",
        "role_family": "Software Engineering",
    },
    {
        "id": "demo-009",
        "title": "Software Engineer, Data Services",
        "company": "Juniper Kite Technologies",
        "location": "Austin, United States",
        "work_arrangement": None,
        "experience_level": "Mid-level",
        "job_type": "Full-time",
        "date_posted": "2026-11-17",
        "skills": ["Scala", "Apache Spark", "Kafka", "SQL"],
        "description": "Contribute to batch and streaming services used by several internal teams. Work includes design reviews, operational improvements, and documentation.",
        "job_url": "https://jobs.example.com/juniper-kite/data-services-engineer",
        "role_family": "Data Engineering",
    },
    {
        "id": "demo-010",
        "title": "Frontend Developer",
        "company": "Soft Harbor Studio",
        "location": "Paris, France",
        "work_arrangement": "Hybrid",
        "experience_level": "Entry level",
        "job_type": "Full-time",
        "date_posted": "2026-11-24",
        "skills": ["JavaScript", "React", "Git"],
        "description": "Build accessible customer-facing interfaces with a small design and engineering team. The team uses code reviews and shared component patterns.",
        "job_url": "https://jobs.example.com/soft-harbor/frontend-developer",
        "role_family": "Software Engineering",
    },
    {
        "id": "demo-011",
        "title": "Software Engineer",
        "company": "Lantern Peak Digital",
        "location": "Remote, Egypt",
        "work_arrangement": "Remote",
        "experience_level": None,
        "job_type": "Full-time",
        "date_posted": "2026-11-29",
        "skills": ["Python", "Java", "Git", "PostgreSQL"],
        "description": "Join a product team improving developer tools and internal services. The listing does not specify an experience level.",
        "job_url": "https://jobs.example.com/lantern-peak/software-engineer",
        "role_family": "Software Engineering",
    },
    {
        "id": "demo-012",
        "title": "Data Engineering Intern",
        "company": "Orchid Stack Research",
        "location": "Cairo, Egypt",
        "work_arrangement": "On-site",
        "experience_level": "Student / No professional experience",
        "job_type": "Internship",
        "date_posted": "2026-11-16",
        "skills": ["Python", "SQL", "MongoDB"],
        "description": "Work with a data mentor on a scoped ingestion project and learn how teams document, test, and operate data workflows.",
        "job_url": "https://jobs.example.com/orchid-stack/data-engineering-intern",
        "role_family": "Data Engineering",
    },
    {
        "id": "demo-013",
        "title": "Cloud Data Engineer",
        "company": "Cloudberry Systems",
        "location": "Amsterdam, Netherlands",
        "work_arrangement": "Remote",
        "experience_level": "Senior",
        "job_type": "Contract",
        "date_posted": "2026-11-21",
        "skills": ["Python", "AWS", "Apache Spark", "Docker"],
        "description": "Help modernize data workloads and improve deployment practices across a cloud platform. This fictional listing includes a flexible remote arrangement.",
        "job_url": "https://jobs.example.com/cloudberry/cloud-data-engineer",
        "role_family": "Data Engineering",
    },
    {
        "id": "demo-014",
        "title": "Security Data Analyst",
        "company": "Amberline Security",
        "location": "Dublin, Ireland",
        "work_arrangement": "On-site",
        "experience_level": "Mid-level",
        "job_type": "Full-time",
        "date_posted": "2026-11-14",
        "skills": ["SQL", "Python", "Data Analysis", "Docker"],
        "description": "Analyze security operations data and maintain clear reporting pipelines. Partner with analysts to improve data quality and incident reporting.",
        "job_url": "https://jobs.example.com/amberline/security-data-analyst",
        "role_family": "Analytics",
    },
    {
        "id": "demo-015",
        "title": "Platform Software Engineer",
        "company": "Willow Circuit Co.",
        "location": "Sydney, Australia",
        "work_arrangement": "Hybrid",
        "experience_level": "Senior",
        "job_type": "Full-time",
        "date_posted": "2026-11-12",
        "skills": ["Scala", "Kafka", "Docker", "AWS"],
        "description": "Improve service reliability and shared platform tooling while helping product teams adopt consistent deployment patterns.",
        "job_url": "https://jobs.example.com/willow-circuit/platform-engineer",
        "role_family": "Software Engineering",
    },
]


def _normalize(value: str) -> str:
    return value.strip().casefold()


def _skill_overlap(profile_skills: list[str], job_skills: list[str]) -> list[str]:
    wanted = {_normalize(skill) for skill in profile_skills if skill.strip()}
    return [skill for skill in job_skills if _normalize(skill) in wanted]


def _role_matches(target_role: str, job: Job) -> bool:
    target = _normalize(target_role)
    title = _normalize(job["title"])
    return bool(target and (target in title or title in target))


def _matches_profile(profile: Profile, job: Job) -> bool:
    return _role_matches(profile.get("target_role", ""), job) or bool(
        _skill_overlap(profile.get("skills", []), job.get("skills", []))
    )


def _posted_date(job: Job) -> date:
    try:
        return date.fromisoformat(job.get("date_posted", ""))
    except (TypeError, ValueError):
        return date.min


def get_recommendations(profile: Profile, filters: RecommendationFilters) -> list[Job]:
    """Return up to ten deterministic demo recommendations for the supplied profile."""
    query = _normalize(filters.get("query", ""))
    arrangement = filters.get("work_arrangement", "Any")
    experience = filters.get("experience_level", "Any")
    job_type = filters.get("job_type", "Any")

    matching: list[tuple[tuple[int, int, int, date], Job]] = []
    for job in MOCK_JOBS:
        if not _matches_profile(profile, job):
            continue
        if query and query not in _normalize(job["title"]) and query not in _normalize(job["company"]):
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

        overlap_count = len(_skill_overlap(profile.get("skills", []), job.get("skills", [])))
        role_match = int(_role_matches(profile.get("target_role", ""), job))
        arrangement_match = int(
            profile.get("work_preference", "Any") in ("Remote", "Hybrid", "On-site")
            and job.get("work_arrangement") == profile.get("work_preference")
        )
        country = profile.get("country", "Any location")
        city = profile.get("city", "").strip().casefold()
        job_location = job.get("location", "").casefold()
        preferred_place = city or (country.casefold() if country != "Any location" else "")
        location_match = int(bool(preferred_place and preferred_place in job_location))
        experience_match = int(
            bool(profile.get("experience_level"))
            and job.get("experience_level") == profile.get("experience_level")
        )
        matching.append(
            ((role_match, overlap_count, arrangement_match + experience_match + location_match, _posted_date(job)), job)
        )

    if filters.get("sort_by", "Best match") == "Most recent":
        matching.sort(key=lambda item: _posted_date(item[1]), reverse=True)
    else:
        matching.sort(key=lambda item: item[0], reverse=True)
    return [job for _, job in matching[:10]]
