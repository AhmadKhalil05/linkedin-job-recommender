"""Operator-facing Streamlit console for collection and pipeline health."""

from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import streamlit as st
from pymongo.errors import PyMongoError

from frontend.components import apply_styles
from frontend.repository import MODES
from frontend.views import render_collector, render_pipeline, render_quality


OPERATIONS = [
    "Collector",
    "Pipeline Monitor",
    "Data Quality",
]


def main() -> None:
    st.set_page_config(
        page_title="Data Console",
        page_icon=None,
        layout="wide",
        initial_sidebar_state="expanded",
    )

    apply_styles()

    with st.sidebar:
        st.markdown("### Data Console")
        st.caption("Collection and processing operations")

        page = st.radio(
            "Operations",
            OPERATIONS,
            key="operations_page",
        )

        st.divider()

        st.caption(
            "Local operator interface · "
            "independent of the user application."
        )

    if page == "Collector":
        render_collector()
    elif page == "Pipeline Monitor":
        render_pipeline()
    else:
        source = st.selectbox(
            "Data source",
            list(MODES),
            key="quality_source",
        )

        try:
            render_quality(MODES[source])
        except PyMongoError:
            st.error(
                "MongoDB is unavailable. "
                "Check the connection and refresh."
            )


if __name__ == "__main__":
    main()
