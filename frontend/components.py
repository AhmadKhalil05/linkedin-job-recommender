"""Reusable Streamlit components and restrained styling for the frontend demo."""

import streamlit as st

from models import Job, Profile


def apply_styles() -> None:
    st.markdown(
        """
        <style>
        :root {
          --page: #F8FAFC;
          --surface: #FFFFFF;
          --ink: #111827;
          --muted: #64748B;
          --line: #DDE3EA;
          --accent: #1D4ED8;
        }
        .stApp { background: var(--page); color: var(--ink); }
        [data-testid="stHeader"] { background: transparent; }
        .block-container { max-width: 1000px; padding: 1.5rem 2rem 3rem; }
        [data-testid="stSidebar"] { background: var(--surface); border-right: 1px solid var(--line); }
        [data-testid="stVerticalBlockBorderWrapper"] {
          background: var(--surface);
          border: 1px solid var(--line);
          border-radius: 8px;
        }
        [data-testid="stForm"] { background: var(--surface); border-color: var(--line); border-radius: 8px; }
        .stButton > button, .stLinkButton > a {
          border-radius: 7px;
          min-height: 2.7rem;
          font-weight: 600;
          transition: border-color 120ms ease, background-color 120ms ease;
        }
        .stButton > button[kind="primary"], .stLinkButton > a[kind="primary"] {
          background: var(--accent);
          border-color: var(--accent);
          color: #FFFFFF;
        }
        .stButton > button:not([kind="primary"]), .stLinkButton > a:not([kind="primary"]) {
          border-color: var(--line);
          color: var(--ink);
        }
        .stTextInput input, .stTextArea textarea, [data-baseweb="select"] > div {
          border-radius: 6px;
        }
        [data-testid="stProgressBar"] > div > div { background: var(--accent); }
        .brand-name { color: var(--ink); font-size: 1rem; font-weight: 700; line-height: 1.2; }
        .brand-caption { color: var(--muted); font-size: 0.72rem; letter-spacing: 0.06em; }
        .demo-label { color: var(--muted); font-size: 0.7rem; font-weight: 700; letter-spacing: 0.1em; text-align: right; }
        .eyebrow { color: var(--accent); font-size: 0.75rem; font-weight: 700; letter-spacing: 0.08em; }
        .muted-copy { color: var(--muted); }
        .step-note { color: var(--muted); font-size: 0.9rem; }
        .job-company { color: var(--muted); font-size: 1rem; }
        .metadata-label { color: var(--muted); font-size: 0.7rem; font-weight: 700; letter-spacing: 0.06em; }
        [data-testid="stExpander"] { border-color: var(--line); border-radius: 7px; }
        @media (max-width: 640px) {
          .block-container { padding: 1rem 0.85rem 2rem; }
          .brand-caption { font-size: 0.65rem; }
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_demo_label() -> None:
    st.markdown('<div class="demo-label">DEMO DATA</div>', unsafe_allow_html=True)


def render_app_header() -> None:
    brand, badge = st.columns([4, 1])
    with brand:
        st.markdown('<div class="brand-name">LinkedIn Job Recommender</div>', unsafe_allow_html=True)
        st.markdown('<div class="brand-caption">PROFILE-BASED JOB DISCOVERY</div>', unsafe_allow_html=True)
    with badge:
        render_demo_label()
    st.divider()


def render_progress(step: int) -> None:
    names = {1: "Career background", 2: "Skills", 3: "Work preferences"}
    st.progress(step / 3, text=f"Step {step} of 3  ·  {names[step]}")


def render_profile_summary(profile: Profile) -> None:
    with st.container(border=True):
        st.subheader("Profile summary")
        left, right = st.columns(2)
        with left:
            st.markdown('<div class="eyebrow">CAREER</div>', unsafe_allow_html=True)
            st.caption("Field")
            st.write(profile.get("field") or "Not specified")
            st.caption("Target role")
            st.write(profile.get("target_role") or "Not specified")
            st.caption("Experience level")
            st.write(profile.get("experience_level") or "Not specified")
        with right:
            st.markdown('<div class="eyebrow">PREFERENCES</div>', unsafe_allow_html=True)
            st.caption("Skills")
            st.write(", ".join(profile.get("skills", [])) or "Not specified")
            st.caption("Preferred location")
            country = profile.get("country", "Any location") or "Any location"
            city = profile.get("city", "").strip()
            st.write(country if country == "Any location" or not city else f"{city}, {country}")
            st.caption("Work arrangement")
            arrangement = profile.get("work_preference", "Any") or "Any"
            st.write("Any arrangement" if arrangement == "Any" else arrangement)


def matching_reasons(profile: Profile, job: Job) -> list[str]:
    reasons = []
    target = profile.get("target_role", "").strip().casefold()
    title = job.get("title", "").casefold()
    if target and (target in title or title in target):
        reasons.append("Matches your target role.")

    skills = {skill.strip().casefold(): skill.strip() for skill in profile.get("skills", []) if skill.strip()}
    overlap = [skill for skill in job.get("skills", []) if skill.casefold() in skills]
    if overlap:
        reasons.append(f"Includes {', '.join(overlap[:3])}.")

    preference = profile.get("work_preference", "Any")
    if preference in ("Remote", "Hybrid", "On-site") and job.get("work_arrangement") == preference:
        reasons.append(f"Matches your {preference.lower()} work preference.")

    country = profile.get("country", "Any location")
    city = profile.get("city", "").strip().casefold()
    location = job.get("location", "").casefold()
    preferred_place = city or (country.casefold() if country != "Any location" else "")
    if preferred_place and preferred_place in location:
        reasons.append("Matches your preferred location.")

    experience = profile.get("experience_level", "")
    if experience and job.get("experience_level") == experience:
        reasons.append("Matches your experience level.")
    return reasons


def render_job_card(job: Job, profile: Profile) -> None:
    with st.container(border=True):
        title_col, date_col = st.columns([4, 1])
        with title_col:
            st.subheader(job.get("title") or "Job title not available")
        with date_col:
            st.markdown('<div class="metadata-label">POSTED</div>', unsafe_allow_html=True)
            st.caption(job.get("date_posted") or "Date not available")

        company = job.get("company") or "Company not available"
        location = job.get("location") or "Location not specified"
        st.markdown(f'<div class="job-company"><strong>{company}</strong> · {location}</div>', unsafe_allow_html=True)
        st.divider()

        arrangement = job.get("work_arrangement") or "Work arrangement not specified"
        experience = job.get("experience_level") or "Experience level not specified"
        job_type = job.get("job_type") or "Job type not specified"
        first_meta, second_meta = st.columns(2)
        with first_meta:
            st.markdown('<div class="metadata-label">WORK ARRANGEMENT</div>', unsafe_allow_html=True)
            st.write(arrangement)
            st.markdown('<div class="metadata-label">EXPERIENCE</div>', unsafe_allow_html=True)
            st.write(experience)
        with second_meta:
            st.markdown('<div class="metadata-label">JOB TYPE</div>', unsafe_allow_html=True)
            st.write(job_type)
            st.markdown('<div class="metadata-label">RELEVANT SKILLS</div>', unsafe_allow_html=True)
            skills = job.get("skills") or []
            st.write(" · ".join(skills) if skills else "Not specified")

        reasons = matching_reasons(profile, job)
        if reasons:
            st.markdown("**Why this matches**")
            for reason in reasons:
                st.markdown(f"- {reason}")

        description = job.get("description")
        with st.expander("Job details and description"):
            st.write(description or "Description not available.")

        url = job.get("job_url")
        if url:
            st.link_button("View job", url, type="primary")
        else:
            st.button("View job", disabled=True, key=f"view_missing_{job.get('id', 'job')}")


def loading_state(message: str = "Loading recommendations..."):
    """Return Streamlit's native spinner context for asynchronous backend adapters."""
    return st.spinner(message)


def render_error_state(message: str, retry_key: str = "retry_recommendations") -> bool:
    st.error(message)
    return st.button("Retry", key=retry_key)
