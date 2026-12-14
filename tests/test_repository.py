from datetime import datetime, timedelta, timezone

import mongomock

from frontend.repository import JobRepository


def test_candidates_are_filtered_before_newest_record_limit():
    repo = JobRepository(mongomock.MongoClient().test)
    now = datetime.now(timezone.utc)
    repo.jobs.insert_many([{"_id": str(i), "id": str(i), "title": "Retail Assistant", "description": "Customer service", "timestamp": now} for i in range(700)])
    repo.jobs.insert_one({"_id": "older", "id": "older", "title": "Data Engineer", "skills": "Python, SQL", "location": "Austin, TX, USA", "timestamp": now - timedelta(days=5)})
    results, coverage = repo.recommendations({"target_role": "Data Engineer", "skills": ["Python"], "country": "United States"}, {}, location_filter="United States", limit=20)
    assert [job["id"] for job, _ in results] == ["older"]
    assert coverage["eligible"] == 1


def test_neutral_preferences_do_not_create_unrelated_matches():
    repo = JobRepository(mongomock.MongoClient().test)
    repo.jobs.insert_one({"_id": "J", "title": "Retail Assistant", "description": "Sales", "location": "USA"})
    results, _ = repo.recommendations({"target_role": "Data Engineer", "skills": ["Python"], "work_preference": "Any"}, {})
    assert results == []


def test_pagination_clamps_after_filters_and_modes_are_separate():
    repo = JobRepository(mongomock.MongoClient().test)
    repo.jobs.insert_many([{"_id": str(i), "id": str(i), "title": "Data Engineer", "_ingestion_mode": "live" if i % 2 else "replay"} for i in range(57)])
    jobs, count, page = repo.jobs_page(repo.job_query(mode="live"), page=100, page_size=10)
    assert count == 28 and page == 3 and len(jobs) == 8
    assert all(job["ingestion_mode"] == "live" for job in jobs)


def test_fulltime_filter_matches_normalized_source_value():
    repo = JobRepository(mongomock.MongoClient().test)
    repo.jobs.insert_one({"_id": "J", "title": "Python Developer", "skills": "Python", "job_type": "fulltime"})
    rows, _ = repo.recommendations({"target_role": "Developer", "skills": ["Python"]}, {"job_type": "Full-time"})
    assert len(rows) == 1


def test_country_count_separates_missing_data_from_no_match():
    repo = JobRepository(mongomock.MongoClient().test)
    repo.jobs.insert_many([{"_id": "a", "title": "Cook", "location": "Berlin, Germany"},
                           {"_id": "b", "title": "Data Engineer", "location": "Sydney, New South Wales, Australia"}])
    assert repo.country_count("Germany") == 1
    assert repo.country_count("United Kingdom") == 0
