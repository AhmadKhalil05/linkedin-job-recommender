"""Small, accessible UI components for the integrated job workspace."""

from datetime import datetime, timezone
import functools
import html
import json
import math
from pathlib import Path

import streamlit as st
from bson import json_util
from pymongo.errors import PyMongoError

from frontend.models import Job, Profile
from frontend.job_data import canonical_skill, compute_match_score, matching_reasons, safe_url, score_breakdown


# Data views re-run on this timer so new jobs appear without a browser refresh.
LIVE_REFRESH_SECONDS = 10


def _esc(value):
    return html.escape("" if value is None else str(value), quote=True)


def live_fragment(func):
    """Re-run a data view on a timer. A fragment re-run skips the page's own error
    handling, so a MongoDB outage is reported here instead of as a traceback."""
    @functools.wraps(func)
    def guarded(*args, **kwargs):
        try:
            return func(*args, **kwargs)
        except PyMongoError:
            st.error("Could not read MongoDB. Start the database or check MONGODB_URI and MONGODB_DATABASE. "
                     f"This view retries every {LIVE_REFRESH_SECONDS} seconds; no demo records are substituted.")
    return st.fragment(guarded, run_every=LIVE_REFRESH_SECONDS)


def render_live_status(detail: str = "") -> None:
    stamp = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    text = f"Live · updated {stamp}" + (f" · {detail}" if detail else "")
    st.markdown(f'<div class="live-status"><span class="live-dot"></span>{_esc(text)}</div>', unsafe_allow_html=True)


def apply_styles():
    st.markdown("<style>" + (Path(__file__).with_name("styles.css")).read_text() + "</style>", unsafe_allow_html=True)


def render_app_header(badge_text: str = "Career Discovery") -> None:
    html_block = (
        '<div class="li-navbar">'
        '<div class="li-brand-wrap">'
        '<div class="li-mark">in</div>'
        '<div>'
        '<div class="li-brand-title">LinkedIn Job Recommender</div>'
        '<div class="li-brand-sub">Jobs, skills and market insights</div>'
        '</div>'
        '</div>'
        f'<div class="li-nav-pill"><span class="li-nav-dot"></span>{_esc(badge_text)}</div>'
        '</div>'
    )
    st.markdown(html_block, unsafe_allow_html=True)


def render_progress(step: int) -> None:
    pct = max(1, min(3, step)) / 3 * 100
    items = [
        (1, "Step 01", "Career Background"),
        (2, "Step 02", "Skills"),
        (3, "Step 03", "Work Preferences"),
    ]
    blocks = [
        f'<div class="li-progress-track"><div class="li-progress-fill" style="width: {pct:.0f}%;"></div></div>',
        '<div class="min-stepper">',
    ]
    for idx, label, name in items:
        if idx < step:
            cls = "done"
            badge = str(idx)
        elif idx == step:
            cls = "active"
            badge = str(idx)
        else:
            cls = ""
            badge = str(idx)
        blocks.append(
            f'<div class="min-step {cls}">'
            f'  <div class="min-step-circle">{badge}</div>'
            f'  <div><div class="min-step-num">{label}</div><div class="min-step-name">{name}</div></div>'
            f"</div>"
        )
    blocks.append("</div>")
    st.markdown("".join(blocks), unsafe_allow_html=True)


def render_skill_pills(skills: list[str], highlighted: set[str] | None = None) -> None:
    if not skills:
        return
    highlighted = highlighted or set()
    tags = []
    for skill in skills:
        cls = "min-tag matched" if skill.strip().casefold() in highlighted else "min-tag"
        tags.append(f'<span class="{cls}">{_esc(skill)}</span>')
    st.markdown(f'<div class="min-tags">{"".join(tags)}</div>', unsafe_allow_html=True)


def render_profile_summary(profile: Profile) -> None:
    country = profile.get("country", "Any location") or "Any location"
    city = profile.get("city", "").strip()
    preferred_loc = country if country == "Any location" or not city else f"{city}, {country}"
    arrangement = profile.get("work_preference", "Any") or "Any"
    arrangement_text = "Any arrangement" if arrangement == "Any" else arrangement
    skills = profile.get("skills", [])
    skills_html = (
        "".join(f'<span class="min-tag matched">{_esc(s)}</span>' for s in skills)
        if skills
        else '<span class="min-tag">Not specified</span>'
    )

    dossier_html = (
        '<div class="dossier-grid">'
        '<div class="dossier-col">'
        '<div class="dossier-eyebrow">Career</div>'
        '<div class="dossier-row"><div class="dossier-label">Field of study</div>'
        f'<div class="dossier-value">{_esc(profile.get("field") or "Not specified")}</div></div>'
        '<div class="dossier-row"><div class="dossier-label">Target role</div>'
        f'<div class="dossier-value">{_esc(profile.get("target_role") or "Not specified")}</div></div>'
        '<div class="dossier-row"><div class="dossier-label">Experience level</div>'
        f'<div class="dossier-value">{_esc(profile.get("experience_level") or "Not specified")}</div></div>'
        '</div>'
        '<div class="dossier-col">'
        '<div class="dossier-eyebrow">Preferences</div>'
        '<div class="dossier-row"><div class="dossier-label">Preferred location</div>'
        f'<div class="dossier-value">{_esc(preferred_loc)}</div></div>'
        '<div class="dossier-row"><div class="dossier-label">Work arrangement</div>'
        f'<div class="dossier-value">{_esc(arrangement_text)}</div></div>'
        f'<div class="dossier-row"><div class="dossier-label">Skills ({len(skills)})</div>'
        f'<div class="min-tags" style="margin-top:0.35rem; margin-bottom:0;">{skills_html}</div></div>'
        '</div>'
        '</div>'
    )
    st.markdown(dossier_html, unsafe_allow_html=True)


def render_kpi_row(items: list[tuple[str, str]]) -> None:
    cards = "".join(
        '<div class="min-kpi">'
        f'<div class="min-kpi-label">{_esc(label)}</div>'
        f'<div class="min-kpi-value">{_esc(value)}</div>'
        '</div>'
        for label, value in items
    )
    st.markdown(f'<div class="min-kpi-grid">{cards}</div>', unsafe_allow_html=True)


def salary_text(job):
    def amount(value):
        return f"{value:,.0f}" if isinstance(value, (float, int)) and math.isfinite(value) else ""
    low, high = amount(job.get("salary_min")), amount(job.get("salary_max"))
    if not low and not high:
        return "Salary not provided"
    bounds = f"{low}–{high}" if low and high else f"From {low}" if low else f"Up to {high}"
    return " ".join(part for part in (job.get("currency", ""), bounds, f"/ {job['salary_interval']}" if job.get("salary_interval") else "(period not specified)") if part)


def render_job_details(job):
    description_tab, facts_tab, record_tab = st.tabs(["Description", "Company and pay", "Source record"])
    with description_tab:
        st.write(job.get("description") or "The source did not provide a description for this observation.")
        st.caption("Skills source: " + job.get("skills_source", "Not available"))
    with facts_tab:
        st.write(salary_text(job))
        raw = job.get("raw", {})
        fields = ["company_industry", "company_num_employees", "company_revenue", "company_addresses", "company_rating", "company_reviews_count", "vacancy_count", "job_function", "job_level", "salary_source", "search_keyword", "target_location"]
        rows = [{"Field": field.replace("_", " ").title(), "Value": str(raw[field])} for field in fields if raw.get(field) is not None and str(raw[field]).strip()]
        if rows:
            st.dataframe(rows, hide_index=True, use_container_width=True)
        if raw.get("company_description"):
            st.write(raw["company_description"])
        company_url = safe_url(raw.get("company_url") or raw.get("company_url_direct"))
        if company_url:
            st.link_button("Company page", company_url)
        direct_url = safe_url(job.get("job_url_direct"))
        if direct_url:
            st.link_button("Employer application page", direct_url)
    with record_tab:
        st.caption(f"Job ID: {job['id']} · Source: {job.get('ingestion_mode', 'unknown')}")
        st.caption(f"Posted: {job.get('date_posted') or 'Not provided'} · Observed (UTC): {job.get('observed_at') or 'Not provided'}")
        raw = job.get("raw", {})
        st.json(json.loads(json_util.dumps(raw)))


def render_job_card(job: Job, profile: Profile, match_score=None, is_new=False):
    score = compute_match_score(profile, job) if match_score is None else match_score
    badge = "min-score-badge high" if score >= 75 else "min-score-badge"
    new_badge = '<span class="min-new-badge">New</span>' if is_new else ""
    meta = [job.get("company"), job.get("location"), job.get("work_arrangement"), job.get("experience_level"), job.get("job_type")]
    with st.container(border=True):
        st.markdown(f'<div class="min-job-top"><div class="min-job-title">{_esc(job["title"])}</div><div class="min-job-badges">{new_badge}<span class="{badge}">{score}/100 compatibility</span></div></div><div class="min-job-meta">' + " &middot; ".join(_esc(value) for value in meta if value) + '</div>', unsafe_allow_html=True)
        wanted = {canonical_skill(skill).casefold() for skill in profile.get("skills", [])}
        render_skill_pills(job.get("skills", []), highlighted=wanted)
        reasons = matching_reasons(profile, job)
        if reasons:
            st.markdown('<div class="min-reasons">' + ' &middot; '.join(_esc(reason) for reason in reasons) + '</div>', unsafe_allow_html=True)
        st.caption(salary_text(job))
        if job.get("date_posted"):
            st.caption("Posted " + job["date_posted"])
        elif job.get("observed_at"):
            st.caption("Publication date unavailable · observed " + job["observed_at"][:10])
        url = safe_url(job.get("job_url"))
        if url:
            st.link_button("Open job posting", url, type="primary")
        # Keyed by job so an open panel stays with its job when new arrivals shift the list.
        with st.expander("Job details and score explanation", key="job_details_" + job["id"]):
            st.dataframe([{"Factor": factor, "Points": value, "Maximum": maximum} for (factor, value), maximum in zip(score_breakdown(profile, job).items(), [35, 40, 10, 10, 5])], hide_index=True, use_container_width=True)
            st.caption("A transparent rule-based score, not an estimated hiring probability. Missing evidence earns no points; location and work defaults are neutral preferences.")
            render_job_details(job)
