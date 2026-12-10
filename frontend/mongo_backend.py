"""Compatibility adapters; the shared repository powers every workspace page."""

from frontend.job_data import filter_jobs as filter_mongo_jobs, normalize_job as normalize_mongo_job
from frontend.repository import get_repository


def fetch_jobs_from_mongo(limit=500):
    return get_repository().jobs_page(page_size=min(limit, 100))[0]
