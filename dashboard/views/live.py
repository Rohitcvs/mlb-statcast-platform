"""Live stream page: the velocity windows and alerts the Spark Structured Streaming job writes during a replay.

These tables are written continuously while `scripts/replay` runs, so this page uses the shortest cache (10 s)
and a fragment that reruns itself every 10 seconds: only the fragment refreshes, not the whole page.
"""

import altair as alt
import db
import formats
import queries
import streamlit as st

st.title("Live stream")
st.caption("Sources: stream.pitcher_velocity_windows, stream.velocity_alerts (written by the Spark streaming job)")

auto = st.toggle("Refresh every 10 s", value=False, help="Turn on while a replay is running.")


@st.fragment(run_every=10 if auto else None)
def live() -> None:
    summary = db.stream(queries.STREAM_SUMMARY).iloc[0]
    if not summary["windows"]:
        st.info("No velocity windows yet. Start a replay (docs/streaming.md) to fill stream.pitcher_velocity_windows.")
        return

    c = st.columns(4)
    c[0].metric("Windows", int(summary["windows"]))
    c[1].metric("Games", int(summary["games"]))
    c[2].metric("Pitchers", int(summary["pitchers"]))
    c[3].metric("Game day (event time)", f"{summary['first_window']:%Y-%m-%d}")
    st.caption(
        f"Windows from {summary['first_window']:%H:%M} to {summary['last_window']:%H:%M} UTC event time · "
        f"last written by Spark {summary['last_write']:%Y-%m-%d %H:%M:%S} UTC"
    )

    st.subheader("Velocity-drop alerts")
    alerts = db.stream(queries.ALERTS)
    if alerts.empty:
        st.caption("No alerts in this replay.")
    else:
        formats.table(alerts)

    st.subheader("A pitcher's windows against his baseline")
    pitchers = db.stream(queries.STREAM_PITCHERS)  # pitchers with an alert first: that's the interesting chart
    names = dict(
        zip(pitchers["pitcher_id"], pitchers["player_name"] + pitchers["has_alert"].map({True: " ⚠", False: ""}))
    )
    if not pitchers.empty:
        pitcher_id = st.selectbox(
            "Pitcher (⚠ = has a velocity-drop alert)", pitchers["pitcher_id"], format_func=names.get
        )
        series = db.stream(queries.STREAM_PITCHER_WINDOWS, (pitcher_id,))
        base = alt.Chart(series).encode(x=alt.X("window_start:T", title="Window start (UTC)"))
        speed = base.mark_line(point=True).encode(
            y=alt.Y("avg_speed:Q", title="mph", scale=alt.Scale(zero=False)),
            color=alt.Color("pitch_type:N", title="Pitch"),
            tooltip=["window_start:T", "pitch_type:N", "tracked_pitches:Q", "avg_speed:Q", "baseline_speed:Q"],
        )
        baseline = base.mark_line(strokeDash=[4, 4], opacity=0.6).encode(
            y="baseline_speed:Q", color=alt.Color("pitch_type:N")
        )
        st.altair_chart((baseline + speed).properties(height=300), width="stretch")
        st.caption("Solid: the 10-minute window's average speed. Dashed: the pitcher's season baseline for the pitch.")

    st.subheader("Most recent windows")
    formats.table(db.stream(queries.RECENT_WINDOWS, (50,)))


live()
