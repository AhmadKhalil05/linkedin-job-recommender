"""User-facing onboarding and local recommendation demo."""

import streamlit as st

from components import (
    apply_styles,
    loading_state,
    render_app_header,
    render_error_state,
    render_job_card,
    render_profile_summary,
    render_progress,
)
from mock_data import get_recommendations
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
    st.session_state.setdefault("field_other", profile.get("field", "") if profile.get("field") not in FIELD_OPTIONS else "")
    st.session_state.setdefault("role_other", profile.get("target_role", "") if profile.get("target_role") not in ROLE_OPTIONS else "")
    st.session_state.setdefault("experience_choice", profile.get("experience_level") or None)
    st.session_state.setdefault("skills_selected", list(profile.get("skills", [])))
    st.session_state.setdefault("country_choice", profile.get("country", "Any location"))
    st.session_state.setdefault("city_choice", profile.get("city", ""))
    st.session_state.setdefault("arrangement_choice", profile.get("work_preference", "Any"))
    st.session_state.setdefault("validation_errors", {})
    st.session_state.setdefault("filter_query", "")
    st.session_state.setdefault("filter_arrangement", "Any")
    st.session_state.setdefault("filter_experience", "Any")
    st.session_state.setdefault("filter_job_type", "Any")
    st.session_state.setdefault("filter_sort", "Best match")


def resolved_answer(choice: str | None, other_value: str) -> str:
    if choice == "Other":
        return other_value.strip()
    return choice or ""


def render_welcome() -> None:
    with st.container(border=True):
        introduction, steps = st.columns([1.65, 1])
        with introduction:
            st.markdown('<div class="eyebrow">A MORE FOCUSED JOB SEARCH</div>', unsafe_allow_html=True)
            st.title("Find jobs that fit your skills.")
            st.write("Tell us about your background and preferences to explore relevant opportunities.")
            st.button(
                "Get started",
                type="primary",
                use_container_width=True,
                on_click=lambda: st.session_state.update(screen="questionnaire", step=1),
            )
        with steps:
            st.subheader("Your path")
            st.markdown("**01  Profile**")
            st.caption("Share your field, role, and skills.")
            st.markdown("**02  Preferences**")
            st.caption("Choose where and how you want to work.")
            st.markdown("**03  Explore**")
            st.caption("Review relevant demo opportunities.")
    st.caption("Three short steps · You can edit your answers before viewing recommendations.")


def render_career_step() -> None:
    profile = st.session_state["profile"]
    errors = st.session_state["validation_errors"]
    render_progress(1)
    with st.container(border=True):
        st.subheader("Career background")
        st.markdown('<div class="step-note">Start with your area of study, the role you want, and your current experience.</div>', unsafe_allow_html=True)
        st.write("")

        field_choice = st.selectbox(
            "What is your field of study or specialization?",
            FIELD_OPTIONS,
            index=None,
            placeholder="Select a field",
            key="field_choice",
        )
        if field_choice == "Other":
            st.text_input("Enter your field or specialization", key="field_other")
        if errors.get("field"):
            st.caption(errors["field"])

        role_choice = st.selectbox(
            "What role are you looking for?",
            ROLE_OPTIONS,
            index=None,
            placeholder="Select a target role",
            key="role_choice",
        )
        if role_choice == "Other":
            st.text_input("Enter your target role", key="role_other")
        if errors.get("target_role"):
            st.caption(errors["target_role"])

        experience = st.selectbox(
            "What is your experience level?",
            EXPERIENCE_OPTIONS,
            index=None,
            placeholder="Select your experience level",
            key="experience_choice",
        )
        if errors.get("experience_level"):
            st.caption(errors["experience_level"])

    current_field = resolved_answer(field_choice, st.session_state.get("field_other", ""))
    current_role = resolved_answer(role_choice, st.session_state.get("role_other", ""))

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
            new_errors["field"] = "Choose a field or enter your own."
        if not current_role:
            new_errors["target_role"] = "Choose a target role or enter your own."
        if not experience:
            new_errors["experience_level"] = "Choose your experience level."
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
        st.session_state["custom_skill_notice"] = "Enter a skill before adding it."


def render_skills_step() -> None:
    render_progress(2)
    profile = st.session_state["profile"]
    options = dedupe_skills([*SKILL_OPTIONS, *profile.get("skills", []), *st.session_state.get("skills_selected", [])])
    with st.container(border=True):
        st.subheader("Skills")
        st.markdown('<div class="step-note">Include skills you have used in coursework, projects, or professional work.</div>', unsafe_allow_html=True)
        st.write("")
        st.multiselect("What skills do you have?", options, key="skills_selected")
        if st.session_state.get("validation_errors", {}).get("skills"):
            st.caption(st.session_state["validation_errors"]["skills"])

        with st.form("custom_skill_form", clear_on_submit=True):
            st.text_input("Add a custom skill", key="custom_skill", placeholder="Enter a skill")
            st.form_submit_button("Add skill", on_click=add_custom_skill)
    if st.session_state.get("custom_skill_notice"):
        st.caption(st.session_state.pop("custom_skill_notice"))

    back_col, continue_col = st.columns(2)
    if back_col.button("Back", key="skills_back", use_container_width=True):
        profile["skills"] = dedupe_skills(st.session_state.get("skills_selected", []))
        st.session_state["validation_errors"] = {}
        st.session_state["step"] = 1
        st.rerun()
    if continue_col.button("Continue", key="skills_continue", type="primary", use_container_width=True):
        skills = dedupe_skills(st.session_state.get("skills_selected", []))
        if not skills:
            st.session_state["validation_errors"] = {"skills": "Select or add at least one skill."}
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
        st.markdown('<div class="step-note">Set your location and work arrangement. You can leave the defaults if you are flexible.</div>', unsafe_allow_html=True)
        st.write("")

        with st.form("work_preferences_form"):
            country = st.selectbox("Where would you like to work?", COUNTRY_OPTIONS, key="country_choice")
            st.text_input("City (optional)", key="city_choice", placeholder="Enter a city")
            arrangement = st.selectbox(
                "What work arrangement do you prefer?",
                ARRANGEMENT_OPTIONS,
                key="arrangement_choice",
            )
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
    st.title("Review your profile")
    st.write("Check your answers before exploring the demo recommendations.")
    render_profile_summary(st.session_state["profile"])
    edit_col, match_col = st.columns(2)
    if edit_col.button("Edit answers", use_container_width=True):
        st.session_state["screen"] = "questionnaire"
        st.session_state["step"] = 1
        st.rerun()
    if match_col.button("Find my matches", type="primary", use_container_width=True):
        st.session_state["screen"] = "results"
        st.rerun()


def clear_result_filters() -> None:
    st.session_state["filter_query"] = ""
    st.session_state["filter_arrangement"] = "Any"
    st.session_state["filter_experience"] = "Any"
    st.session_state["filter_job_type"] = "Any"
    st.session_state["filter_sort"] = "Best match"


def render_results() -> None:
    profile = st.session_state["profile"]
    summary_location = profile.get("country", "Any location") or "Any location"
    if profile.get("city"):
        summary_location = f"{profile['city']}, {summary_location}"
    results_title, edit_action = st.columns([4, 1])
    with results_title:
        st.title("Recommended jobs")
        st.caption(
            f"For {profile.get('target_role') or 'your target role'} · "
            f"{summary_location} · "
            f"{'Any arrangement' if profile.get('work_preference') == 'Any' else profile.get('work_preference')}"
        )
    with edit_action:
        if st.button("Edit preferences", key="edit_preferences", use_container_width=True):
            st.session_state["screen"] = "questionnaire"
            st.session_state["step"] = 1
            st.rerun()

    with st.sidebar:
        st.header("Filter recommendations")
        st.caption("Refine the demo results without changing your saved profile.")
        st.divider()
        st.text_input("Job title or company", key="filter_query", placeholder="Search demo jobs")
        st.selectbox("Work arrangement", FILTER_ARRANGEMENTS, key="filter_arrangement")
        st.selectbox("Experience level", FILTER_EXPERIENCE, key="filter_experience")
        st.selectbox("Job type", FILTER_JOB_TYPES, key="filter_job_type")
        st.selectbox("Sort by", ["Best match", "Most recent"], key="filter_sort")
        st.button("Clear filters", on_click=clear_result_filters, use_container_width=True)

    filters: RecommendationFilters = {
        "query": st.session_state["filter_query"],
        "work_arrangement": st.session_state["filter_arrangement"],
        "experience_level": st.session_state["filter_experience"],
        "job_type": st.session_state["filter_job_type"],
        "sort_by": st.session_state["filter_sort"],
    }
    try:
        with loading_state("Preparing demo recommendations..."):
            recommendations = get_recommendations(profile, filters)
    except Exception:
        retry = render_error_state(
            "Recommendations could not be prepared. Retry or edit your profile and try again.",
            retry_key="retry_demo_recommendations",
        )
        if retry:
            st.rerun()
        return

    st.caption(f"DEMO RESULTS  ·  {len(recommendations)} jobs found")
    if not recommendations:
        st.info(
            "No jobs match the current profile and filters. Edit your preferences or clear filters to explore the demo records. "
            "The demo does not silently relax your choices."
        )
        return
    for job in recommendations:
        render_job_card(job, profile)


def main() -> None:
    st.set_page_config(
        page_title="LinkedIn Job Recommender",
        page_icon=None,
        layout="wide",
        initial_sidebar_state="collapsed",
    )
    apply_styles()
    initialize_state()
    render_app_header()

    screen = st.session_state["screen"]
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
