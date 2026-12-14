from datetime import datetime, timezone

from frontend.job_data import (
    canonical_skill, compute_match_score, extract_skills, filter_jobs, infer_arrangement,
    infer_experience, normalize_job, normalize_types, place_matches, safe_url, score_breakdown,
)


def test_skill_aliases_are_deduplicated_before_scoring():
    skills, source = extract_skills({"skills": "Spark, Apache Spark, PySpark, SQL"})
    assert skills == ["Apache Spark", "SQL"]
    assert source == "Source skills field"
    assert canonical_skill("pyspark") == "Apache Spark"


def test_keyword_boundaries_and_ambiguous_go():
    skills, source = extract_skills({"description": "JavaScript, C++, PostgreSQL and Spark. Go to our site; expertise in Golang."})
    assert set(skills) == {"JavaScript", "C++", "PostgreSQL", "Apache Spark", "Go"}
    assert "Java" not in skills and "SQL" not in skills
    assert source.startswith("Dictionary")
    assert extract_skills({"description": "Go to our careers page."})[0] == []


def test_missing_publication_date_is_not_observation_date():
    job = normalize_job({"id": "J1", "timestamp": datetime(2026, 12, 9, tzinfo=timezone.utc)})
    assert job["date_posted"] == ""
    assert job["observed_at"].startswith("2026-12-09")


def test_experience_uses_words_not_javascript_substring():
    assert infer_experience({"title": "JavaScript Developer"}) is None
    assert infer_experience({"title": "Associate Data Engineer"}) == "Entry level"
    assert infer_experience({"title": "Data Engineer II"}) == "Mid-level"
    assert infer_experience({"title": "Principal Engineer"}) == "Senior"


def test_unknown_remote_is_not_false_and_hybrid_takes_precedence():
    assert infer_arrangement({}) is None
    assert infer_arrangement({"is_remote": False}) == "On-site"
    assert infer_arrangement({"is_remote": True, "work_from_home_type": "Hybrid remote"}) == "Hybrid"


def test_job_types_and_country_aliases_match_the_ui_labels():
    assert normalize_types("fulltime, contract, part_time") == ["Full-time", "Contract", "Part-time"]
    assert place_matches("Seattle, WA, USA", "United States")
    assert not place_matches("Sydney, Australia", "United States")
    assert not place_matches("Paris, USA", "France", "Paris")
    job = normalize_job({"id": "J", "title": "Engineer", "job_type": "fulltime,contract", "location": "Seattle, USA"})
    assert filter_jobs([job], {"job_type": "Contract"}, "United States") == [job]
    assert filter_jobs([job], {"job_type": "Part-time"}) == []


def test_match_score_reports_the_same_factors_as_its_explanation():
    profile = {"target_role": "Data Engineer", "skills": ["Spark", "SQL"], "experience_level": "Entry level", "country": "United States", "work_preference": "Remote"}
    job = normalize_job({"id": "J", "title": "Data Engineer", "skills": ["Apache Spark", "SQL"], "job_level": "Entry level", "location": "New York, USA", "is_remote": True})
    assert score_breakdown(profile, job) == {"Role": 35, "Skills": 40, "Work arrangement": 10, "Experience": 10, "Location": 5}
    assert compute_match_score(profile, job) == 100


def test_safe_links_reject_active_schemes_and_credentials():
    assert safe_url("https://www.linkedin.com/jobs/view/123")
    for value in ["javascript:alert(1)", "file:///tmp/test", "data:text/html,x", "https://user:secret@example.com", "http://"]:
        assert safe_url(value) == ""


def test_country_matches_only_the_final_location_part():
    assert place_matches("Berlin, Berlin, Germany", "Germany")
    assert place_matches("München, Bayern, Deutschland", "Germany")
    assert place_matches("London, England, United Kingdom", "United Kingdom")
    assert not place_matches("Sydney, New South Wales, Australia", "United Kingdom")
    assert not place_matches("Berlin, MD, USA", "Germany")
    assert not place_matches("Greater Chicago Area", "United States")
