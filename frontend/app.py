"""User-facing onboarding and job recommendation platform UI."""

import importlib

import streamlit as st

import components as _components
import mongo_backend as _mongo_backend

importlib.reload(_components)
importlib.reload(_mongo_backend)
from components import (
    apply_styles,
    compute_match_score,
    loading_state,
    render_app_header,
    render_error_state,
    render_job_card,
    render_kpi_row,
    render_profile_summary,
    render_progress,
    render_skill_pills,
)
from mongo_backend import fetch_jobs_from_mongo, filter_mongo_jobs
from models import Profile, RecommendationFilters


FIELD_OPTIONS = [
    "Computer Science",
    "Software Engineering",
    "Data Science and AI",
    "Information Systems",
    "Cybersecurity",
    "Other",
]
ROLE_OPTIONS = [
    "Data Engineer",
    "Software Engineer",
    "Machine Learning Engineer",
    "Data Analyst",
    "Backend Developer",
    "Frontend Developer",
    "Other",
]
SKILL_OPTIONS = [
    "Python",
    "SQL",
    "Java",
    "Scala",
    "Apache Spark",
    "Kafka",
    "MongoDB",
    "PostgreSQL",
    "JavaScript",
    "React",
    "Git",
    "Docker",
    "AWS",
    "Machine Learning",
    "Data Analysis",
]
EXPERIENCE_OPTIONS = [
    "Student / No professional experience",
    "Entry level",
    "Mid-level",
    "Senior",
]
COUNTRY_OPTIONS = [
    "Any location",
    "Australia",
    "Canada",
    "Egypt",
    "France",
    "Germany",
    "India",
    "Netherlands",
    "United Kingdom",
    "United States",
]
ARRANGEMENT_OPTIONS = ["Any", "Remote", "Hybrid", "On-site"]
FILTER_ARRANGEMENTS = ["Any", "Remote", "Hybrid", "On-site", "Not specified"]
FILTER_EXPERIENCE = ["Any", *EXPERIENCE_OPTIONS, "Not specified"]
FILTER_JOB_TYPES = ["Any", "Full-time", "Contract", "Part-time", "Internship", "Not specified"]


def default_profile() -> Profile:
    return {
        "field": "",
        "target_role": "",
        "skills": [],
        "experience_level": "",
        "country": "Any location",
        "city": "",
        "work_preference": "Any",
    }


def dedupe_skills(skills: list[str]) -> list[str]:
    unique: list[str] = []
    seen: set[str] = set()
    for skill in skills:
        clean = str(skill).strip()
        identity = clean.casefold()
        if clean and identity not in seen:
            seen.add(identity)
            unique.append(clean)
    return unique


def selected_choice(value: str, options: list[str]) -> str | None:
    if value in options:
        return value
    return "Other" if value else None


def initialize_state() -> None:
    st.session_state.setdefault("screen", "welcome")
    st.session_state.setdefault("step", 1)
    st.session_state.setdefault("profile", default_profile())
    profile = st.session_state["profile"]
    st.session_state.setdefault("field_choice", selected_choice(profile.get("field", ""), FIELD_OPTIONS))
    st.session_state.setdefault("role_choice", selected_choice(profile.get("target_role", ""), ROLE_OPTIONS))
    st.session_state.setdefault(
        "field_other",
        profile.get("field", "") if profile.get("field") not in FIELD_OPTIONS else "",
    )
    st.session_state.setdefault(
        "role_other",
        profile.get("target_role", "") if profile.get("target_role") not in ROLE_OPTIONS else "",
    )
    st.session_state.setdefault("experience_choice", profile.get("experience_level") or None)
    st.session_state.setdefault("skills_selected", list(profile.get("skills", [])))
    st.session_state.setdefault("country_choice", profile.get("country", "Any location"))
    st.session_state.setdefault("city_choice", profile.get("city", ""))
    st.session_state.setdefault("arrangement_choice", profile.get("work_preference", "Any"))
    st.session_state.setdefault("validation_errors", {})
    st.session_state.setdefault("filter_query", "")
    st.session_state.setdefault("filter_location", "Any location")
    st.session_state.setdefault("filter_arrangement", "Any")
    st.session_state.setdefault("filter_experience", "Any")
    st.session_state.setdefault("filter_job_type", "Any")
    st.session_state.setdefault("filter_min_score", 0)
    st.session_state.setdefault("filter_sort", "Best match")


def resolved_answer(choice: str | None, other_value: str) -> str:
    if choice == "Other":
        return other_value.strip()
    return choice or ""


def render_field_error(message: str | None) -> None:
    if message:
        st.markdown(f'<div class="field-error">{message}</div>', unsafe_allow_html=True)


def render_welcome() -> None:
    with st.container(border=True):
        introduction, steps = st.columns([1.6, 1.05], gap="large")
        with introduction:
            st.markdown('<div class="hero-eyebrow">Personalized Job Discovery</div>', unsafe_allow_html=True)
            st.markdown(
                '<h1 class="hero-heading">Find roles that match <span class="hero-accent">your skills and career goals.</span></h1>',
                unsafe_allow_html=True,
            )
            st.markdown(
                '<p class="hero-copy">Answer three short questions about your background, technical stack, and work preferences to unlock relevant opportunities ranked specifically for you.</p>',
                unsafe_allow_html=True,
            )
            st.button(
                "Get started",
                type="primary",
                use_container_width=True,
                on_click=lambda: st.session_state.update(screen="questionnaire", step=1),
            )
        with steps:
            path_html = (
                '<div class="path-item">'
                '<div class="path-num">Step 01</div>'
                '<div class="path-title">Career Background</div>'
                '<div class="path-desc">Select your field of study, target role, and experience level.</div>'
                '</div>'
                '<div class="path-item">'
                '<div class="path-num">Step 02</div>'
                '<div class="path-title">Core Skills</div>'
                '<div class="path-desc">Choose the technologies and tools you want to work with.</div>'
                '</div>'
                '<div class="path-item" style="margin-bottom:0;">'
                '<div class="path-num">Step 03</div>'
                '<div class="path-title">Work Preferences</div>'
                '<div class="path-desc">Set your preferred location and remote, hybrid, or on-site setup.</div>'
                '</div>'
            )
            st.markdown(path_html, unsafe_allow_html=True)
    st.caption("Takes under a minute. You can review and edit your answers at any point.")


def render_career_step() -> None:
    profile = st.session_state["profile"]
    errors = st.session_state["validation_errors"]
    render_progress(1)
    with st.container(border=True):
        st.subheader("Career background")
        st.markdown(
            '<div class="step-note">Tell us about your area of study, the role you are targeting, and your current experience level.</div>',
            unsafe_allow_html=True,
        )

        field_choice = st.selectbox(
            "What is your field of study or specialization?",
            FIELD_OPTIONS,
            index=None,
            placeholder="Select a field",
            key="field_choice",
        )
        if field_choice == "Other":
            st.text_input("Enter your field or specialization", key="field_other")
        render_field_error(errors.get("field"))

        role_choice = st.selectbox(
            "What role are you looking for?",
            ROLE_OPTIONS,
            index=None,
            placeholder="Select a target role",
            key="role_choice",
        )
        if role_choice == "Other":
            st.text_input("Enter your target role", key="role_other")
        render_field_error(errors.get("target_role"))

        experience = st.selectbox(
            "What is your experience level?",
            EXPERIENCE_OPTIONS,
            index=None,
            placeholder="Select your experience level",
            key="experience_choice",
        )
        render_field_error(errors.get("experience_level"))

    current_field = resolved_answer(field_choice, st.session_state.get("field_other", ""))
    current_role = resolved_answer(role_choice, st.session_state.get("role_other", ""))

    st.write("")
    back_col, continue_col = st.columns([1, 1])
    if back_col.button("Back", key="career_back", use_container_width=True):
        if current_field:
            profile["field"] = current_field
        if current_role:
            profile["target_role"] = current_role
        if experience:
            profile["experience_level"] = experience
        st.session_state["validation_errors"] = {}
        st.session_state["screen"] = "welcome"
        st.rerun()

    if continue_col.button("Continue", key="career_continue", type="primary", use_container_width=True):
        new_errors = {}
        if not current_field:
            new_errors["field"] = "Please choose a field or enter your own."
        if not current_role:
            new_errors["target_role"] = "Please choose a target role or enter your own."
        if not experience:
            new_errors["experience_level"] = "Please choose your experience level."
        if new_errors:
            st.session_state["validation_errors"] = new_errors
            st.rerun()
        profile.update(field=current_field, target_role=current_role, experience_level=experience)
        st.session_state["validation_errors"] = {}
        st.session_state["step"] = 2
        st.rerun()


def add_custom_skill() -> None:
    profile = st.session_state["profile"]
    raw_skill = st.session_state.get("custom_skill", "").strip()
    selected = st.session_state.get("skills_selected", [])
    merged = dedupe_skills([*profile.get("skills", []), *selected, raw_skill])
    if raw_skill:
        st.session_state["skills_selected"] = merged
        profile["skills"] = merged
        st.session_state["custom_skill_notice"] = f"Added {raw_skill}."
    else:
        st.session_state["custom_skill_notice"] = "Enter a skill name before adding it."


def render_skills_step() -> None:
    render_progress(2)
    profile = st.session_state["profile"]
    options = dedupe_skills([*SKILL_OPTIONS, *profile.get("skills", []), *st.session_state.get("skills_selected", [])])
    with st.container(border=True):
        st.subheader("Skills")
        st.markdown(
            '<div class="step-note">Select skills you have used in coursework, personal projects, or work experience.</div>',
            unsafe_allow_html=True,
        )
        st.multiselect("What skills do you have?", options, key="skills_selected")
        selected_preview = dedupe_skills(st.session_state.get("skills_selected", []))
        if selected_preview:
            render_skill_pills(selected_preview, highlighted={s.casefold() for s in selected_preview})
        render_field_error(st.session_state.get("validation_errors", {}).get("skills"))

        with st.form("custom_skill_form", clear_on_submit=True):
            col_in, col_btn = st.columns([3.5, 1])
            with col_in:
                st.text_input("Add another skill", key="custom_skill", placeholder="e.g. Airflow, TypeScript, Go")
            with col_btn:
                st.write("")
                st.write("")
                st.form_submit_button("Add", on_click=add_custom_skill, use_container_width=True)
    if st.session_state.get("custom_skill_notice"):
        st.caption(st.session_state.pop("custom_skill_notice"))

    st.write("")
    back_col, continue_col = st.columns(2)
    if back_col.button("Back", key="skills_back", use_container_width=True):
        profile["skills"] = dedupe_skills(st.session_state.get("skills_selected", []))
        st.session_state["validation_errors"] = {}
        st.session_state["step"] = 1
        st.rerun()
    if continue_col.button("Continue", key="skills_continue", type="primary", use_container_width=True):
        skills = dedupe_skills(st.session_state.get("skills_selected", []))
        if not skills:
            st.session_state["validation_errors"] = {"skills": "Please select or add at least one skill."}
            st.rerun()
        profile["skills"] = skills
        st.session_state["validation_errors"] = {}
        st.session_state["step"] = 3
        st.rerun()


def render_preferences_step() -> None:
    profile = st.session_state["profile"]
    render_progress(3)
    with st.container(border=True):
        st.subheader("Work preferences")
        st.markdown(
            '<div class="step-note">Set your preferred location and work arrangement. Leave the defaults if you are open to any option.</div>',
            unsafe_allow_html=True,
        )

        with st.form("work_preferences_form"):
            country = st.selectbox("Preferred country or region", COUNTRY_OPTIONS, key="country_choice")
            st.text_input("City (optional)", key="city_choice", placeholder="Enter a city")
            arrangement = st.selectbox(
                "Preferred work arrangement",
                ARRANGEMENT_OPTIONS,
                key="arrangement_choice",
            )
            st.write("")
            back_col, review_col = st.columns(2)
            go_back = back_col.form_submit_button("Back", use_container_width=True)
            review = review_col.form_submit_button("Review profile", type="primary", use_container_width=True)

    if go_back:
        profile.update(
            country=country or "Any location",
            city=st.session_state.get("city_choice", "").strip(),
            work_preference=arrangement or "Any",
        )
        st.session_state["step"] = 2
        st.rerun()
    if review:
        profile.update(
            country=country or "Any location",
            city=st.session_state.get("city_choice", "").strip(),
            work_preference=arrangement or "Any",
        )
        st.session_state["screen"] = "review"
        st.rerun()


def render_questionnaire() -> None:
    step = st.session_state["step"]
    if step == 1:
        render_career_step()
    elif step == 2:
        render_skills_step()
    else:
        render_preferences_step()


def render_review() -> None:
    st.subheader("Review your profile")
    st.markdown(
        '<div class="step-note">Confirm your answers below before viewing your recommended jobs.</div>',
        unsafe_allow_html=True,
    )
    with st.container(border=True):
        render_profile_summary(st.session_state["profile"])
    st.write("")
    edit_col, match_col = st.columns(2)
    if edit_col.button("Edit answers", use_container_width=True):
        st.session_state["screen"] = "questionnaire"
        st.session_state["step"] = 1
        st.rerun()
    if match_col.button("Find matching jobs", type="primary", use_container_width=True):
        st.session_state["screen"] = "results"
        st.rerun()


def clear_result_filters() -> None:
    st.session_state["filter_query"] = ""
    st.session_state["filter_location"] = "Any location"
    st.session_state["filter_arrangement"] = "Any"
    st.session_state["filter_experience"] = "Any"
    st.session_state["filter_job_type"] = "Any"
    st.session_state["filter_min_score"] = 0
    st.session_state["filter_sort"] = "Best match"


def render_results() -> None:
    profile = st.session_state["profile"]
    summary_location = profile.get("country", "Any location") or "Any location"
    if profile.get("city"):
        summary_location = f"{profile['city']}, {summary_location}"

    results_title, edit_action = st.columns([4, 1.1])
    with results_title:
        st.subheader("Recommended jobs")
        st.caption(
            f"Tailored for {profile.get('target_role') or 'your target role'}  ·  "
            f"{summary_location}  ·  "
            f"{'Any arrangement' if profile.get('work_preference') == 'Any' else profile.get('work_preference')}"
        )
    with edit_action:
        if st.button("Edit profile", key="edit_preferences", use_container_width=True):
            st.session_state["screen"] = "questionnaire"
            st.session_state["step"] = 1
            st.rerun()

    try:
        with loading_state("Loading tailored jobs from MongoDB..."):
            all_jobs = fetch_jobs_from_mongo()
    except Exception as exc:
        retry = render_error_state(
            f"Could not connect to MongoDB ({exc}). Make sure MongoDB is running on localhost:27017.",
            retry_key="retry_mongo_recommendations",
        )
        if retry:
            st.rerun()
        return

    job_locations = sorted({job["location"] for job in all_jobs if job.get("location")})
    with st.sidebar:
        st.subheader("Filter jobs")
        st.caption("Refine your matches without changing your profile.")
        st.divider()
        st.text_input("Job role, company, or skill", key="filter_query", placeholder="Search title, company, or skill")
        location_options = ["Any location", *sorted(set(COUNTRY_OPTIONS[1:] + job_locations))]
        if st.session_state["filter_location"] not in location_options:
            st.session_state["filter_location"] = "Any location"
        st.selectbox("Location", location_options, key="filter_location")
        st.selectbox("Work arrangement", FILTER_ARRANGEMENTS, key="filter_arrangement")
        st.selectbox("Experience level", FILTER_EXPERIENCE, key="filter_experience")
        st.selectbox("Job type", FILTER_JOB_TYPES, key="filter_job_type")
        st.slider("Minimum match score (%)", 0, 100, step=5, key="filter_min_score")
        st.selectbox("Sort by", ["Best match", "Most recent"], key="filter_sort")
        st.button("Clear filters", on_click=clear_result_filters, use_container_width=True)

    filters: RecommendationFilters = {
        "query": st.session_state["filter_query"],
        "work_arrangement": st.session_state["filter_arrangement"],
        "experience_level": st.session_state["filter_experience"],
        "job_type": st.session_state["filter_job_type"],
        "sort_by": st.session_state["filter_sort"],
    }

    if not all_jobs:
        st.info("No jobs are stored in MongoDB yet. Once jobs are ingested into `linkedin_job_recommender.jobs`, they will appear here.")
        return

    filtered_jobs = filter_mongo_jobs(all_jobs, filters, location_filter=st.session_state["filter_location"])
    min_score = int(st.session_state["filter_min_score"])
    scored = [(job, compute_match_score(profile, job)) for job in filtered_jobs]
    scored = [(job, score) for job, score in scored if score >= min_score]
    if st.session_state["filter_sort"] == "Most recent":
        scored.sort(key=lambda item: (item[0].get("date_posted", ""), item[1]), reverse=True)
    else:
        scored.sort(key=lambda item: (item[1], item[0].get("date_posted", "")), reverse=True)

    strong_matches = sum(1 for _, score in scored if score >= 75)
    remote_roles = sum(1 for job, _ in scored if job.get("work_arrangement") == "Remote")
    render_kpi_row(
        [
            ("Available Matches", str(len(scored))),
            ("Strong Matches (75%+)", str(strong_matches)),
            ("Remote Opportunities", str(remote_roles)),
        ]
    )

    if not scored:
        st.info("No jobs match your current sidebar filters. Try clearing filters or lowering the minimum match score.")
        return

    for job, score in scored:
        render_job_card(job, profile, match_score=score)


def main() -> None:
    st.set_page_config(
        page_title="LinkedIn Job Recommender",
        page_icon=None,
        layout="wide",
        initial_sidebar_state="auto",
    )
    apply_styles()
    initialize_state()

    screen = st.session_state["screen"]
    badge_map = {
        "welcome": "Career Discovery",
        "questionnaire": f"Step {st.session_state['step']} of 3",
        "review": "Profile Review",
        "results": "Your Matches",
    }
    render_app_header(badge_text=badge_map.get(screen, "Career Discovery"))

    if screen == "welcome":
        render_welcome()
    elif screen == "questionnaire":
        render_questionnaire()
    elif screen == "review":
        render_review()
    else:
        render_results()


if __name__ == "__main__":
    main()
