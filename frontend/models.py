"""Typed contracts for the local recommendation demo."""

from typing import NotRequired, TypedDict


class Profile(TypedDict):
    field: str
    target_role: str
    skills: list[str]
    experience_level: str
    country: str
    city: str
    work_preference: str


class Job(TypedDict):
    id: str
    title: str
    company: str
    location: str
    work_arrangement: str | None
    experience_level: str | None
    job_type: str
    date_posted: str
    skills: list[str]
    description: str | None
    job_url: str
    role_family: NotRequired[str]


class RecommendationFilters(TypedDict):
    query: str
    work_arrangement: str
    experience_level: str
    job_type: str
    sort_by: str
