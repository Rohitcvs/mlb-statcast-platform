"""Statcast dashboard: the entry point.

    streamlit run dashboard/app.py      (or: docker compose --profile dashboard up -d dashboard)

st.navigation turns the five page scripts into a sidebar menu. Streamlit reruns the selected page's script
top to bottom on every interaction (pick a pitcher, move a slider); the caches in db.py are what keep those
reruns cheap, because an unchanged query is answered from memory instead of PostgreSQL.
"""

import streamlit as st

st.set_page_config(page_title="Statcast dashboard", page_icon="⚾", layout="wide")

pages = st.navigation(
    [
        st.Page("views/pitcher.py", title="Pitcher", icon="🎯", default=True),
        st.Page("views/hitter.py", title="Hitter", icon="🏏"),
        st.Page("views/leaderboards.py", title="Leaderboards", icon="🏆"),
        st.Page("views/live.py", title="Live stream", icon="📡"),
        st.Page("views/health.py", title="Data health", icon="🩺"),
    ]
)
pages.run()
