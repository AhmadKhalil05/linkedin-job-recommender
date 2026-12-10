"""Compatibility entry point for the unified Streamlit workspace."""

from pathlib import Path
import sys

import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from frontend.app import main

if "workspace" not in st.session_state:
    st.session_state["workspace"] = "Market Analytics"
main()
