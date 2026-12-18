"""Leaderboards: hitters, pitchers and individual pitches, with minimum-sample filters.

The minimum filters are applied in SQL (WHERE pa >= %s), so the slider value becomes part of the cache key: each
distinct minimum is one cached result. Sorting is done by st.dataframe in the browser: click any column header.
"""

import db
import formats
import queries
import streamlit as st

st.title("Leaderboards")
season = db.marts(queries.SEASON)["season"].iloc[0]
st.caption(f"{season} season · click a column header to sort · sources: marts.mart_hitter_season, "
           "marts.mart_pitcher_season, marts.mart_pitch_arsenal")  # fmt: skip

hitters, pitchers, pitches = st.tabs(["Hitters", "Pitchers", "Pitches"])

with hitters:
    min_pa = st.slider("Minimum PA", 0, 700, 300, step=25, key="min_pa")
    df = db.marts(queries.HITTER_LEADERS, (min_pa,))
    st.caption(f"{len(df)} hitters with ≥ {min_pa} PA, by wOBA")
    formats.table(df, height=560)

with pitchers:
    min_pitches = st.slider("Minimum pitches thrown", 0, 3500, 1500, step=100, key="min_pitches")
    df = db.marts(queries.PITCHER_LEADERS, (min_pitches,))
    st.caption(f"{len(df)} pitchers with ≥ {min_pitches} pitches, by K-BB%")
    formats.table(df, height=560)

with pitches:
    min_type = st.slider("Minimum pitches of the type", 0, 2000, 300, step=50, key="min_type")
    df = db.marts(queries.PITCH_LEADERS, (min_type,))
    st.caption(f"{len(df)} pitcher + pitch types with ≥ {min_type} pitches, by whiff%")
    formats.table(df, height=560)
