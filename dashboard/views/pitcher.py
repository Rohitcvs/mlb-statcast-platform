"""Pitcher page: season line, arsenal, velocity by game, and velocity_drop alerts from the stream."""

import altair as alt
import db
import formats
import queries
import streamlit as st

pitchers = db.marts(queries.PITCHER_LIST)
if pitchers.empty:
    st.info("No pitchers in marts.mart_pitcher_season yet. Run the daily pipeline (or dbt build) first.")
    st.stop()

# ?pitcher=<MLBAM id> in the URL selects a pitcher, so a view can be linked or bookmarked.
ids = pitchers["player_id"].tolist()
names = dict(zip(pitchers["player_id"], pitchers["player_name"] + " · " + pitchers["teams"]))
requested = st.query_params.get("pitcher")
default = ids.index(int(requested)) if requested and requested.isdigit() and int(requested) in ids else 0
pitcher_id = st.selectbox("Pitcher (most pitches first)", ids, index=default, format_func=names.get)
st.query_params["pitcher"] = str(pitcher_id)

season = db.marts(queries.PITCHER_SEASON, (pitcher_id,)).iloc[0]
st.title(season["player_name"])
st.caption(
    f"Throws {season['throws']} · {season['teams']} · {season['games']} games · "
    f"{'qualified' if season['is_qualified'] else 'not qualified'} · source: marts.mart_pitcher_season"
)

c = st.columns(7)
c[0].metric("IP", season["ip_display"])
c[1].metric("BF", int(season["batters_faced"]))
c[2].metric("K%", formats.pct(season["k_pct"]))
c[3].metric("BB%", formats.pct(season["bb_pct"]))
c[4].metric("FIP", "–" if season["fip"] is None else f"{season['fip']:.2f}")
c[5].metric("xwOBA allowed", formats.rate(season["xwoba_allowed"]))
c[6].metric("Barrel% allowed", formats.pct(season["barrel_pct_allowed"]))

st.subheader("Arsenal")
st.caption("source: marts.mart_pitch_arsenal (whiff% = whiffs / swings, CSW% = (called strikes + whiffs) / pitches)")
formats.table(db.marts(queries.ARSENAL, (pitcher_id,)))

st.subheader("Velocity by game")
games = db.marts(queries.VELOCITY_BY_GAME, (pitcher_id,))
if games.empty:
    st.info("No tracked velocities for this pitcher.")
else:
    st.caption("Average velocity per pitch type per game · source: marts.mart_pitcher_game_velocity")
    chart = (
        alt.Chart(games)
        .mark_line(point=True)
        .encode(
            x=alt.X("game_date:T", title=None),
            y=alt.Y("avg_velo:Q", title="Avg velocity (mph)", scale=alt.Scale(zero=False)),
            color=alt.Color("pitch_name:N", title="Pitch"),
            tooltip=["game_date:T", "pitch_name:N", "pitches:Q", "avg_velo:Q", "max_velo:Q"],
        )
        .properties(height=320)
    )
    st.altair_chart(chart, width="stretch")

st.subheader("Velocity-drop alerts (stream)")
alerts = db.stream(queries.PITCHER_ALERTS, (pitcher_id,))
if alerts.empty:
    st.caption("No velocity_drop alerts for this pitcher in stream.velocity_alerts.")
else:
    st.caption(
        "A 10-minute window (≥ 5 tracked pitches) averaging ≥ 2 mph under the pitcher's season baseline "
        "· source: stream.velocity_alerts"
    )
    formats.table(alerts)
