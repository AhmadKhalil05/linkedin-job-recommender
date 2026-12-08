"""LinkedIn-themed UI components with smooth animations and custom header."""

import html

import streamlit as st

from models import Job, Profile


def _esc(value: object) -> str:
    return html.escape("" if value is None else str(value), quote=True)


def apply_styles() -> None:
    st.markdown(
        """
        <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Plus+Jakarta+Sans:wght@600;700;800&display=swap');

        :root {
          --li-bg: #F4F2EE;
          --li-surface: #FFFFFF;
          --li-blue: #0A66C2;
          --li-blue-dark: #004182;
          --li-blue-soft: #EBF4FD;
          --li-green: #057642;
          --li-green-soft: #EDF7F1;
          --li-ink: #191919;
          --li-ink-soft: #434343;
          --li-muted: #666666;
          --li-border: #E0DFDC;
          --li-border-hover: #BDBBB6;
        }

        /* Animations */
        @keyframes fadeSlideUp {
          0% {
            opacity: 0;
            transform: translateY(14px);
          }
          100% {
            opacity: 1;
            transform: translateY(0);
          }
        }

        @keyframes fadeIn {
          0% { opacity: 0; }
          100% { opacity: 1; }
        }

        @keyframes pulseRing {
          0% { box-shadow: 0 0 0 0 rgba(10, 102, 194, 0.35); }
          70% { box-shadow: 0 0 0 7px rgba(10, 102, 194, 0); }
          100% { box-shadow: 0 0 0 0 rgba(10, 102, 194, 0); }
        }

        @keyframes shimmerBar {
          0% { background-position: 0% 50%; }
          100% { background-position: 200% 50%; }
        }

        @media (prefers-reduced-motion: reduce) {
          *, *::before, *::after {
            animation-duration: 0.01ms !important;
            transition-duration: 0.01ms !important;
          }
        }

        html, body, [class*="css"], .stApp {
          font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
          color: var(--li-ink);
          background-color: var(--li-bg);
        }

        h1, h2, h3 {
          font-family: 'Plus Jakarta Sans', 'Inter', sans-serif !important;
          letter-spacing: -0.025em;
          color: var(--li-ink) !important;
        }

        /* Remove Streamlit default top bar, deploy button, menu & footer */
        [data-testid="stToolbar"],
        [data-testid="stDecoration"],
        [data-testid="stStatusWidget"],
        [data-testid="stAppDeployButton"],
        #MainMenu,
        footer {
          display: none !important;
          visibility: hidden !important;
        }

        [data-testid="stHeader"] {
          background: transparent !important;
          border-bottom: none !important;
          height: 0 !important;
          min-height: 0 !important;
          padding: 0 !important;
        }

        .block-container {
          max-width: 1040px;
          padding: 1.5rem 2.25rem 4rem !important;
          animation: fadeIn 0.35s ease-out;
        }

        /* Sidebar */
        [data-testid="stSidebar"] {
          background-color: var(--li-surface);
          border-right: 1px solid var(--li-border);
        }

        /* Cards & Forms */
        [data-testid="stVerticalBlockBorderWrapper"] {
          background: var(--li-surface);
          border: 1px solid var(--li-border);
          border-radius: 12px;
          padding: 0.45rem 0.35rem;
          box-shadow: 0 2px 6px rgba(0, 0, 0, 0.04);
          transition: transform 200ms cubic-bezier(0.16, 1, 0.3, 1),
                      border-color 200ms ease,
                      box-shadow 220ms ease;
          animation: fadeSlideUp 0.45s cubic-bezier(0.16, 1, 0.3, 1) both;
        }

        [data-testid="stVerticalBlockBorderWrapper"]:hover {
          border-color: rgba(10, 102, 194, 0.38);
          box-shadow: 0 10px 24px -8px rgba(10, 102, 194, 0.14);
          transform: translateY(-2px);
        }

        [data-testid="stForm"] {
          background: #FAF9F7;
          border: 1px solid var(--li-border);
          border-radius: 10px;
        }

        /* LinkedIn Buttons */
        .stButton > button, .stLinkButton > a {
          border-radius: 999px !important;
          min-height: 2.65rem;
          font-weight: 600;
          font-size: 0.9rem;
          padding: 0 1.25rem;
          transition: transform 160ms ease, box-shadow 180ms ease, background-color 160ms ease, border-color 160ms ease;
        }

        .stButton > button:hover, .stLinkButton > a:hover {
          transform: translateY(-1px);
        }

        .stButton > button[kind="primary"],
        .stLinkButton > a[kind="primary"],
        [data-testid="stFormSubmitButton"] > button[kind="primaryFormSubmit"] {
          background-color: var(--li-blue) !important;
          border: 1px solid var(--li-blue) !important;
          color: #FFFFFF !important;
          box-shadow: 0 4px 12px rgba(10, 102, 194, 0.22);
        }

        .stButton > button[kind="primary"]:hover,
        .stLinkButton > a[kind="primary"]:hover,
        [data-testid="stFormSubmitButton"] > button[kind="primaryFormSubmit"]:hover {
          background-color: var(--li-blue-dark) !important;
          border-color: var(--li-blue-dark) !important;
          box-shadow: 0 6px 18px rgba(10, 102, 194, 0.32);
          color: #FFFFFF !important;
        }

        .stButton > button:not([kind="primary"]),
        .stLinkButton > a:not([kind="primary"]) {
          background-color: #FFFFFF !important;
          border: 1px solid var(--li-blue) !important;
          color: var(--li-blue) !important;
        }

        .stButton > button:not([kind="primary"]):hover,
        .stLinkButton > a:not([kind="primary"]):hover {
          background-color: var(--li-blue-soft) !important;
          border-color: var(--li-blue-dark) !important;
          color: var(--li-blue-dark) !important;
        }

        /* Inputs */
        .stTextInput input,
        .stTextArea textarea,
        [data-baseweb="select"] > div {
          background-color: #FFFFFF !important;
          border: 1px solid #C8C6C2 !important;
          border-radius: 8px !important;
          color: var(--li-ink) !important;
          transition: border-color 150ms ease, box-shadow 150ms ease;
        }

        .stTextInput input:focus,
        .stTextArea textarea:focus {
          border-color: var(--li-blue) !important;
          box-shadow: 0 0 0 2px rgba(10, 102, 194, 0.16) !important;
        }

        [data-baseweb="tag"] {
          background-color: var(--li-blue-soft) !important;
          border: 1px solid rgba(10, 102, 194, 0.3) !important;
          border-radius: 999px !important;
          color: var(--li-blue-dark) !important;
        }

        [data-testid="stExpander"] {
          background: #FAF9F7;
          border: 1px solid var(--li-border);
          border-radius: 10px;
        }

        /* LinkedIn Brand Navbar */
        .li-navbar {
          display: flex;
          align-items: center;
          justify-content: space-between;
          gap: 1rem;
          background: var(--li-surface);
          border: 1px solid var(--li-border);
          border-radius: 12px;
          padding: 0.85rem 1.25rem;
          margin-bottom: 1.4rem;
          box-shadow: 0 2px 8px rgba(0, 0, 0, 0.03);
          animation: fadeSlideUp 0.35s cubic-bezier(0.16, 1, 0.3, 1);
        }

        .li-brand-wrap {
          display: flex;
          align-items: center;
          gap: 0.75rem;
        }

        .li-mark {
          width: 38px;
          height: 38px;
          border-radius: 8px;
          background: var(--li-blue);
          color: #FFFFFF;
          font-family: 'Plus Jakarta Sans', sans-serif;
          font-weight: 800;
          font-size: 1.2rem;
          display: flex;
          align-items: center;
          justify-content: center;
          letter-spacing: -0.04em;
          box-shadow: 0 4px 12px rgba(10, 102, 194, 0.25);
          flex-shrink: 0;
        }

        .li-brand-title {
          font-family: 'Plus Jakarta Sans', 'Inter', sans-serif;
          font-size: 1.12rem;
          font-weight: 700;
          color: var(--li-ink);
          line-height: 1.15;
          letter-spacing: -0.02em;
        }

        .li-brand-sub {
          font-size: 0.78rem;
          color: var(--li-muted);
          margin-top: 2px;
        }

        .li-nav-pill {
          display: inline-flex;
          align-items: center;
          gap: 0.45rem;
          padding: 0.34rem 0.85rem;
          border-radius: 999px;
          background: var(--li-blue-soft);
          border: 1px solid rgba(10, 102, 194, 0.22);
          color: var(--li-blue-dark);
          font-size: 0.76rem;
          font-weight: 600;
          white-space: nowrap;
        }

        .li-nav-dot {
          width: 7px;
          height: 7px;
          border-radius: 50%;
          background: var(--li-blue);
          animation: pulseRing 2.2s infinite;
        }

        /* Welcome Hero */
        .hero-eyebrow {
          display: inline-block;
          padding: 0.28rem 0.75rem;
          border-radius: 999px;
          background: var(--li-blue-soft);
          color: var(--li-blue);
          font-size: 0.72rem;
          font-weight: 700;
          letter-spacing: 0.06em;
          text-transform: uppercase;
          margin-bottom: 0.85rem;
        }

        .hero-heading {
          font-family: 'Plus Jakarta Sans', 'Inter', sans-serif;
          font-size: clamp(1.9rem, 3.6vw, 2.6rem);
          font-weight: 800;
          line-height: 1.12;
          letter-spacing: -0.03em;
          color: var(--li-ink);
          margin: 0 0 0.85rem 0;
        }

        .hero-accent {
          color: var(--li-blue);
        }

        .hero-copy {
          font-size: 0.98rem;
          line-height: 1.65;
          color: var(--li-ink-soft);
          margin-bottom: 1.45rem;
          max-width: 500px;
        }

        .path-item {
          padding: 0.9rem 1rem;
          border: 1px solid var(--li-border);
          border-radius: 10px;
          background: #FAF9F7;
          margin-bottom: 0.7rem;
          transition: transform 180ms ease, border-color 180ms ease, background-color 180ms ease;
          animation: fadeSlideUp 0.5s cubic-bezier(0.16, 1, 0.3, 1) both;
        }

        .path-item:nth-child(1) { animation-delay: 0.06s; }
        .path-item:nth-child(2) { animation-delay: 0.14s; }
        .path-item:nth-child(3) { animation-delay: 0.22s; }

        .path-item:hover {
          transform: translateX(4px);
          border-color: rgba(10, 102, 194, 0.35);
          background: var(--li-blue-soft);
        }

        .path-num {
          font-family: 'Plus Jakarta Sans', sans-serif;
          font-size: 0.72rem;
          font-weight: 700;
          color: var(--li-blue);
          letter-spacing: 0.06em;
          text-transform: uppercase;
        }

        .path-title {
          font-family: 'Plus Jakarta Sans', sans-serif;
          font-size: 0.95rem;
          font-weight: 700;
          color: var(--li-ink);
          margin-top: 2px;
        }

        .path-desc {
          font-size: 0.82rem;
          color: var(--li-muted);
          margin-top: 2px;
          line-height: 1.45;
        }

        /* Animated Stepper */
        .li-progress-track {
          width: 100%;
          height: 5px;
          background: #E2E0DC;
          border-radius: 999px;
          overflow: hidden;
          margin-bottom: 0.85rem;
        }

        .li-progress-fill {
          height: 100%;
          border-radius: 999px;
          background: linear-gradient(90deg, #0A66C2, #378FE9, #0A66C2);
          background-size: 200% 100%;
          transition: width 0.45s cubic-bezier(0.16, 1, 0.3, 1);
          animation: shimmerBar 2.8s linear infinite;
        }

        .min-stepper {
          display: grid;
          grid-template-columns: repeat(3, minmax(0, 1fr));
          gap: 0.75rem;
          margin-bottom: 1.25rem;
        }

        .min-step {
          display: flex;
          align-items: center;
          gap: 0.7rem;
          padding: 0.75rem 0.95rem;
          border-radius: 10px;
          border: 1px solid var(--li-border);
          background: var(--li-surface);
          transition: border-color 200ms ease, box-shadow 200ms ease;
        }

        .min-step.active {
          border-color: var(--li-blue);
          background: var(--li-blue-soft);
          box-shadow: 0 4px 14px rgba(10, 102, 194, 0.1);
        }

        .min-step.done {
          border-color: rgba(5, 118, 66, 0.35);
          background: var(--li-green-soft);
        }

        .min-step-circle {
          width: 28px;
          height: 28px;
          border-radius: 50%;
          display: flex;
          align-items: center;
          justify-content: center;
          font-size: 0.78rem;
          font-weight: 700;
          flex-shrink: 0;
          background: #EAE8E4;
          color: var(--li-muted);
        }

        .min-step.active .min-step-circle {
          background: var(--li-blue);
          color: #FFFFFF;
          animation: pulseRing 2s infinite;
        }

        .min-step.done .min-step-circle {
          background: var(--li-green);
          color: #FFFFFF;
        }

        .min-step-num {
          font-size: 0.68rem;
          font-weight: 700;
          letter-spacing: 0.06em;
          text-transform: uppercase;
          color: var(--li-muted);
        }

        .min-step.active .min-step-num { color: var(--li-blue); }
        .min-step.done .min-step-num { color: var(--li-green); }

        .min-step-name {
          font-family: 'Plus Jakarta Sans', sans-serif;
          font-size: 0.9rem;
          font-weight: 700;
          color: var(--li-ink);
        }

        .step-note {
          color: var(--li-muted);
          font-size: 0.9rem;
          margin-bottom: 0.75rem;
        }

        .field-error {
          padding: 0.5rem 0.75rem;
          border-radius: 8px;
          border: 1px solid #FCA5A5;
          background: #FEF2F2;
          color: #991B1B;
          font-size: 0.82rem;
          margin: 0.3rem 0 0.65rem;
          animation: fadeSlideUp 0.25s ease-out;
        }

        /* Profile Summary */
        .dossier-grid {
          display: grid;
          grid-template-columns: repeat(2, minmax(0, 1fr));
          gap: 1.15rem;
          padding: 0.4rem 0.2rem;
        }

        .dossier-col {
          padding: 1rem 1.15rem;
          border: 1px solid var(--li-border);
          border-radius: 10px;
          background: #FAF9F7;
        }

        .dossier-eyebrow {
          font-size: 0.7rem;
          font-weight: 700;
          letter-spacing: 0.08em;
          text-transform: uppercase;
          color: var(--li-blue);
          margin-bottom: 0.8rem;
        }

        .dossier-row { margin-bottom: 0.75rem; }
        .dossier-row:last-child { margin-bottom: 0; }

        .dossier-label {
          font-size: 0.75rem;
          color: var(--li-muted);
        }

        .dossier-value {
          font-size: 0.95rem;
          font-weight: 600;
          color: var(--li-ink);
          margin-top: 1px;
        }

        /* User Summary KPIs */
        .min-kpi-grid {
          display: grid;
          grid-template-columns: repeat(3, minmax(0, 1fr));
          gap: 0.9rem;
          margin: 0.85rem 0 1.4rem;
        }

        .min-kpi {
          background: var(--li-surface);
          border: 1px solid var(--li-border);
          border-radius: 10px;
          padding: 0.95rem 1.15rem;
          animation: fadeSlideUp 0.4s cubic-bezier(0.16, 1, 0.3, 1) both;
          transition: transform 180ms ease, border-color 180ms ease;
        }

        .min-kpi:hover {
          transform: translateY(-2px);
          border-color: rgba(10, 102, 194, 0.35);
        }

        .min-kpi-label {
          font-size: 0.72rem;
          font-weight: 600;
          text-transform: uppercase;
          letter-spacing: 0.06em;
          color: var(--li-muted);
        }

        .min-kpi-value {
          font-family: 'Plus Jakarta Sans', sans-serif;
          font-size: 1.65rem;
          font-weight: 700;
          color: var(--li-blue);
          margin-top: 0.2rem;
          font-variant-numeric: tabular-nums;
        }

        /* Job Cards */
        .min-job-top {
          display: flex;
          align-items: flex-start;
          justify-content: space-between;
          gap: 1rem;
          margin-bottom: 0.35rem;
        }

        .min-job-title {
          font-family: 'Plus Jakarta Sans', sans-serif;
          font-size: 1.14rem;
          font-weight: 700;
          color: var(--li-blue-dark);
          letter-spacing: -0.02em;
          line-height: 1.3;
        }

        .min-job-meta {
          font-size: 0.875rem;
          color: var(--li-muted);
          margin-bottom: 0.85rem;
        }

        .min-job-meta strong {
          color: var(--li-ink);
          font-weight: 600;
        }

        .min-score-badge {
          display: inline-flex;
          align-items: center;
          padding: 0.26rem 0.72rem;
          border-radius: 999px;
          font-family: 'Plus Jakarta Sans', sans-serif;
          font-size: 0.78rem;
          font-weight: 700;
          white-space: nowrap;
          border: 1px solid rgba(10, 102, 194, 0.25);
          background: var(--li-blue-soft);
          color: var(--li-blue-dark);
        }

        .min-score-badge.high {
          background: var(--li-green-soft);
          border-color: rgba(5, 118, 66, 0.32);
          color: var(--li-green);
        }

        .min-tags {
          display: flex;
          flex-wrap: wrap;
          gap: 0.4rem;
          margin: 0.25rem 0 0.85rem;
        }

        .min-tag {
          display: inline-flex;
          align-items: center;
          padding: 0.22rem 0.68rem;
          border-radius: 999px;
          font-size: 0.75rem;
          font-weight: 500;
          background: #F4F2EE;
          border: 1px solid var(--li-border);
          color: var(--li-ink-soft);
          transition: transform 140ms ease, background-color 140ms ease;
        }

        .min-tag:hover {
          transform: translateY(-1px);
        }

        .min-tag.matched {
          background: var(--li-blue-soft);
          border-color: rgba(10, 102, 194, 0.35);
          color: var(--li-blue-dark);
          font-weight: 600;
        }

        .min-reasons {
          font-size: 0.82rem;
          color: var(--li-ink-soft);
          padding: 0.55rem 0.85rem;
          border-left: 3px solid var(--li-blue);
          background: #F8FAFC;
          border-radius: 0 8px 8px 0;
          margin-bottom: 0.85rem;
        }

        @media (max-width: 720px) {
          .block-container { padding: 1rem 0.9rem 2.5rem !important; }
          .min-stepper, .dossier-grid, .min-kpi-grid { grid-template-columns: 1fr; }
          .li-navbar { flex-direction: column; align-items: flex-start; }
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_app_header(badge_text: str = "Career Discovery") -> None:
    html_block = (
        '<div class="li-navbar">'
        '<div class="li-brand-wrap">'
        '<div class="li-mark">in</div>'
        '<div>'
        '<div class="li-brand-title">LinkedIn Job Recommender</div>'
        '<div class="li-brand-sub">Tailored opportunities matched to your skills and preferences</div>'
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
            badge = "✓"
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


def compute_match_score(profile: Profile, job: Job) -> int:
    """Compute a deterministic 0-100 compatibility score from profile overlap."""
    score = 0

    target = profile.get("target_role", "").strip().casefold()
    title = job.get("title", "").casefold()
    if target:
        if target == title:
            score += 35
        elif target in title or title in target:
            score += 28
        else:
            target_tokens = {tok for tok in target.split() if len(tok) > 2}
            title_tokens = {tok for tok in title.split() if len(tok) > 2}
            if target_tokens & title_tokens:
                score += 18

    user_skills = {s.strip().casefold() for s in profile.get("skills", []) if s.strip()}
    job_skills = [s.strip() for s in (job.get("skills") or []) if s.strip()]
    if user_skills and job_skills:
        matched_count = sum(1 for s in job_skills if s.casefold() in user_skills)
        score += round((matched_count / len(job_skills)) * 40)
    elif not user_skills:
        score += 20

    preference = profile.get("work_preference", "Any")
    arrangement = job.get("work_arrangement")
    if preference == "Any" or (arrangement and arrangement == preference):
        score += 10

    experience = profile.get("experience_level", "")
    if not experience or job.get("experience_level") == experience:
        score += 10

    country = profile.get("country", "Any location")
    city = profile.get("city", "").strip().casefold()
    location = job.get("location", "").casefold()
    preferred_place = city or (country.casefold() if country != "Any location" else "")
    if not preferred_place or preferred_place in location:
        score += 5

    return max(0, min(100, score))


def matching_reasons(profile: Profile, job: Job) -> list[str]:
    reasons = []
    target = profile.get("target_role", "").strip().casefold()
    title = job.get("title", "").casefold()
    if target and (target in title or title in target):
        reasons.append("Matches target role")

    skills = {skill.strip().casefold(): skill.strip() for skill in profile.get("skills", []) if skill.strip()}
    overlap = [skill for skill in job.get("skills", []) if skill.casefold() in skills]
    if overlap:
        reasons.append(f"Matched skills: {', '.join(overlap[:4])}")

    preference = profile.get("work_preference", "Any")
    if preference in ("Remote", "Hybrid", "On-site") and job.get("work_arrangement") == preference:
        reasons.append(f"Matches {preference.lower()} preference")

    country = profile.get("country", "Any location")
    city = profile.get("city", "").strip().casefold()
    location = job.get("location", "").casefold()
    preferred_place = city or (country.casefold() if country != "Any location" else "")
    if preferred_place and preferred_place in location:
        reasons.append("Matches preferred location")

    experience = profile.get("experience_level", "")
    if experience and job.get("experience_level") == experience:
        reasons.append("Matches experience level")
    return reasons


def render_job_card(job: Job, profile: Profile, match_score: int | None = None) -> None:
    title = job.get("title") or "Untitled Role"
    company = job.get("company") or "Company not specified"
    location = job.get("location") or "Location not specified"
    date_posted = job.get("date_posted") or ""
    arrangement = job.get("work_arrangement") or ""
    experience = job.get("experience_level") or ""
    job_type = job.get("job_type") or ""
    job_skills = job.get("skills") or []

    score = compute_match_score(profile, job) if match_score is None else match_score
    badge_cls = "min-score-badge high" if score >= 75 else "min-score-badge"

    user_skills = {s.strip().casefold() for s in profile.get("skills", []) if s.strip()}
    tags_html = [
        f'<span class="{"min-tag matched" if s.strip().casefold() in user_skills else "min-tag"}">{_esc(s)}</span>'
        for s in job_skills
    ]
    skills_section = f'<div class="min-tags">{"".join(tags_html)}</div>' if tags_html else ""

    reasons = matching_reasons(profile, job)
    reasons_html = (
        f'<div class="min-reasons">{" &middot; ".join(_esc(r) for r in reasons)}</div>'
        if reasons
        else ""
    )

    meta_bits = [f"<strong>{_esc(company)}</strong>", _esc(location)]
    if arrangement:
        meta_bits.append(_esc(arrangement))
    if experience:
        meta_bits.append(_esc(experience))
    if job_type:
        meta_bits.append(_esc(job_type))
    if date_posted:
        meta_bits.append(f"Posted {_esc(date_posted)}")
    meta_html = " &middot; ".join(meta_bits)

    card_html = (
        '<div class="min-job-top">'
        f'<div class="min-job-title">{_esc(title)}</div>'
        f'<span class="{badge_cls}">{score}% Match</span>'
        '</div>'
        f'<div class="min-job-meta">{meta_html}</div>'
        f'{skills_section}'
        f'{reasons_html}'
    )

    with st.container(border=True):
        st.markdown(card_html, unsafe_allow_html=True)

        action_col, details_col = st.columns([1.15, 3.35])
        with action_col:
            url = job.get("job_url")
            if url:
                st.link_button("Apply on LinkedIn", url, type="primary", use_container_width=True)
            else:
                st.button(
                    "Apply on LinkedIn",
                    disabled=True,
                    key=f"view_missing_{job.get('id', 'job')}",
                    use_container_width=True,
                )
        with details_col:
            with st.expander("Role description"):
                st.write(job.get("description") or "Full role details are available on the LinkedIn job posting.")


def loading_state(message: str = "Finding matching roles..."):
    return st.spinner(message)


def render_error_state(message: str, retry_key: str = "retry_recommendations") -> bool:
    st.error(message)
    return st.button("Retry", key=retry_key)
