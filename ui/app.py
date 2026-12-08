"""Streamlit entry point for the Batch overview and Speed."""
import os
from pathlib import Path
from runpy import run_path

import streamlit as st

from ui.speed import speed_dashboard

ui_dir = Path(__file__).resolve().parent
gold = run_path(str(ui_dir.parent / "batch" / "gold" / "dashboard.py"))
gold["configure_dashboard"]()

styles = (ui_dir / "dashboard.css").read_text(encoding="utf-8")
st.markdown(f"<style>{styles}</style>", unsafe_allow_html=True)


def select_page(page):
    st.session_state.dashboard_page = page


page = st.session_state.setdefault("dashboard_page", "overview")
with st.sidebar:
    with st.container(key="dashboard_nav"):
        st.markdown(
            '<div class="dashboard-brand"><span aria-hidden="true">♫</span>'
            '<strong>Music Analytics</strong></div>',
            unsafe_allow_html=True,
        )
        for name, label, icon in (
            ("overview", "Tổng quan", ":material/dashboard:"),
            ("speed", "Speed", ":material/bolt:"),
        ):
            st.button(
                label, key=f"nav_{name}", icon=icon,
                type="primary" if page == name else "secondary",
                use_container_width=True,
                on_click=select_page, args=(name,),
            )

with st.container(key="dashboard_content"):
    if page == "overview":
        gold["gold_dashboard"](os.getenv("MUSIC_API_URL", "http://localhost:8001"))
    else:
        speed_dashboard(os.getenv("SPEED_API_URL", "http://127.0.0.1:8002"), gold["get_json"])
