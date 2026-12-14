"""User-facing onboarding and job recommendation platform UI."""

import json
import math
from pathlib import Path
import sys

# Supports both `streamlit run app.py` and the previous frontend entry point.
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st
from pymongo.errors import PyMongoError
from frontend.components import (
    apply_styles, live_fragment, render_app_header, render_job_card, render_kpi_row,
    render_live_status, render_profile_summary, render_progress, render_skill_pills,
)
from frontend.job_data import canonical_skill
from frontend.repository import get_repository
from frontend.models import Profile, RecommendationFilters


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
        clean = canonical_skill(str(skill).strip())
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
                '<p class="hero-copy">Complete three short steps about your background, technical stack, and work preferences to unlock relevant opportunities ranked specifically for you.</p>',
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
        st.session_state["filter_location"] = st.session_state["profile"].get("country", "Any location")
        st.session_state["filter_arrangement"] = st.session_state["profile"].get("work_preference", "Any")
        st.rerun()


def clear_result_filters() -> None:
    st.session_state["filter_query"] = ""
    st.session_state["filter_location"] = "Any location"
    st.session_state["filter_arrangement"] = "Any"
    st.session_state["filter_experience"] = "Any"
    st.session_state["filter_job_type"] = "Any"
    st.session_state["filter_min_score"] = 0
    st.session_state["filter_sort"] = "Best match"


def render_results(mode=None):
    profile = st.session_state["profile"]
    heading, action = st.columns([4, 1])
    heading.subheader("Recommended jobs")
    heading.caption(f"{profile.get('target_role')} · {profile.get('country')} · {profile.get('work_preference')}")
    if action.button("Edit profile", use_container_width=True):
        st.session_state.update(screen="questionnaire", step=1)
        st.rerun()
    st.caption("Rule-based compatibility: role 35, skills 40, work arrangement 10, experience 10, location 5. Use the filters below for strict preferences.")
    with st.sidebar:
        st.divider()
        st.subheader("Recommendation filters")
        st.text_input("Role, company or skill", key="filter_query")
        st.selectbox("Preferred location", COUNTRY_OPTIONS, key="filter_location")
        st.selectbox("Work arrangement", FILTER_ARRANGEMENTS, key="filter_arrangement")
        st.selectbox("Experience level", FILTER_EXPERIENCE, key="filter_experience")
        st.selectbox("Job type", FILTER_JOB_TYPES, key="filter_job_type")
        st.slider("Minimum compatibility score", 0, 100, step=5, key="filter_min_score")
        st.selectbox("Sort by", ["Best match", "Most recent"], key="filter_sort")
        st.button("Clear recommendation filters", on_click=clear_result_filters, use_container_width=True)
    filters = {
        "query": st.session_state["filter_query"], "work_arrangement": st.session_state["filter_arrangement"],
        "experience_level": st.session_state["filter_experience"], "job_type": st.session_state["filter_job_type"],
        "sort_by": st.session_state["filter_sort"],
    }
    live_recommendations(profile, filters, mode, st.session_state["filter_location"], st.session_state["filter_min_score"])


def newly_arrived(signature: str, ids: list[str]) -> set[str]:
    """IDs that entered this result set after it was first shown; changing the profile or filters starts a new baseline."""
    feed = st.session_state.get("live_feed")
    if not feed or feed["signature"] != signature:
        st.session_state["live_feed"] = {"signature": signature, "seen": set(ids), "new": set()}
        return set()
    arrived = set(ids) - feed["seen"]
    feed["seen"] |= arrived
    feed["new"] |= arrived
    return feed["new"] & set(ids)


@live_fragment
def live_recommendations(profile, filters, mode, location, min_score):
    repo = get_repository()
    ranked, coverage = repo.recommendations(profile, filters, mode=mode, location_filter=location)
    scored, listed = [], set()
    for job, score in ranked:
        if score >= min_score and job["id"] not in listed:
            listed.add(job["id"])
            scored.append((job, score))
    signature = json.dumps([profile, filters, mode, location, min_score], sort_keys=True, default=str)
    new_ids = newly_arrived(signature, [job["id"] for job, _ in scored])
    render_live_status(f"{len(new_ids):,} new since you opened these results" if new_ids else "new matching jobs appear here automatically")
    render_kpi_row([("Matching candidates", f"{len(scored):,}"), ("Compatibility 75+", f"{sum(score >= 75 for _, score in scored):,}"), ("Remote roles", f"{sum(job['work_arrangement'] == 'Remote' for job, _ in scored):,}")])
    st.caption(f"Ranked {coverage['loaded']:,} of {coverage['eligible']:,} database candidates after the query/location/source filters. The ranking scan is capped at {coverage['cap']:,}; Job Explorer can browse the entire collection.")
    if coverage["eligible"] > coverage["cap"]:
        st.info("Narrow the role, skill or location filter to compare a smaller candidate set. The score is not a global ranking of unseen candidates.")
    if not scored:
        if location != "Any location" and repo.country_count(location, mode) == 0:
            st.info(f"No jobs have been collected for {location} yet. Add {location} to the collector's locations in the Data Console, or set Preferred location to Any location.")
        else:
            st.info("No relevant jobs match these preferences yet. New matches appear here automatically; you can also broaden the filters or add skills.")
        return
    per_page = 10
    pages = max(1, math.ceil(len(scored) / per_page))
    # Keyed so the page survives refreshes; clamped because the result count can shrink.
    st.session_state["recommendation_page"] = min(st.session_state.get("recommendation_page", 1), pages)
    page = st.number_input("Recommendation page", min_value=1, max_value=pages, step=1, key="recommendation_page")
    for job, score in scored[(int(page) - 1) * per_page:int(page) * per_page]:
        render_job_card(job, profile, match_score=score, is_new=job["id"] in new_ids)


def main():
    st.set_page_config(
        page_title="Career Explorer",
        page_icon=None,
        layout="wide",
        initial_sidebar_state="expanded",
    )

    apply_styles()
    initialize_state()

    pages = [
        "For you",
        "Browse jobs",
        "Market insights",
        "Market trends",
    ]

    if st.session_state.get("user_page") not in pages:
        st.session_state["user_page"] = pages[0]

    with st.sidebar:
        st.markdown("### Career Explorer")
        st.caption("Find your next role. Understand the market.")

        page = st.radio(
            "Navigation",
            pages,
            key="user_page",
            label_visibility="collapsed",
        )

        st.divider()

        profile = st.session_state["profile"]

        st.markdown("**Your profile**")

        if profile.get("target_role"):
            st.write(profile["target_role"])

            st.caption(
                profile.get("experience_level")
                or "Experience not selected"
            )

            st.caption(
                f"{len(profile.get('skills', []))} skills selected"
            )
        else:
            st.caption(
                "Answer a few questions to personalize your results."
            )

    render_app_header(page)

    if page == "For you":
        if st.session_state["screen"] == "results":
            render_results(mode=None)

        else:
            with st.container(key="profile_flow"):
                screen = st.session_state["screen"]

                if screen == "welcome":
                    render_welcome()

                elif screen == "questionnaire":
                    render_questionnaire()

                else:
                    render_review()

    else:
        from frontend.views import (
            render_explorer,
            render_market,
            render_trends,
        )

        try:
            if page == "Browse jobs":
                render_explorer(mode=None)

            elif page == "Market insights":
                render_market(mode=None)

            elif page == "Market trends":
                render_trends(mode=None)

        except PyMongoError:
            st.error(
                "Job data is temporarily unavailable. "
                "Check the database connection."
            )


if __name__ == "__main__":
    main()