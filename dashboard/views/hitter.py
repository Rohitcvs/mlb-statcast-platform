"""Hitter page: the season line from marts.mart_hitter_season, with which numbers are validated against Savant."""

import db
import formats
import queries
import streamlit as st

hitters = db.marts(queries.HITTER_LIST)
if hitters.empty:
    st.info("No hitters in marts.mart_hitter_season yet. Run the daily pipeline (or dbt build) first.")
    st.stop()

ids = hitters["player_id"].tolist()
names = dict(zip(hitters["player_id"], hitters["player_name"] + " · " + hitters["teams"]))
requested = st.query_params.get("hitter")
default = ids.index(int(requested)) if requested and requested.isdigit() and int(requested) in ids else 0
hitter_id = st.selectbox("Hitter (most plate appearances first)", ids, index=default, format_func=names.get)
st.query_params["hitter"] = str(hitter_id)

h = db.marts(queries.HITTER_SEASON, (hitter_id,)).iloc[0]
st.title(h["player_name"])
st.caption(
    f"Bats {h['bats']} · {h['teams']} · {h['games']} games · "
    f"{'qualified' if h['is_qualified'] else 'not qualified'} · source: marts.mart_hitter_season"
)

c = st.columns(7)
c[0].metric("PA ✓", int(h["pa"]))
c[1].metric("wOBA ✓", formats.rate(h["woba"]))
c[2].metric("xwOBA ✓", formats.rate(h["xwoba"]))
c[3].metric("K% ✓", formats.pct(h["k_pct"]))
c[4].metric("BB% ✓", formats.pct(h["bb_pct"]))
c[5].metric("Barrel%", formats.pct(h["barrel_pct"]))
c[6].metric("Hard-hit%", formats.pct(h["hard_hit_pct"]))

if h["xwoba"] is None or h["xwoba"] != h["xwoba"]:
    st.caption("xwOBA is empty: no plate appearance with a tracked batted ball or a strikeout/walk to estimate.")

st.subheader("Slash line and counting stats")
formats.table(
    db.marts(queries.HITTER_SEASON, (hitter_id,))[
        [
            "ab",
            "h",
            "doubles",
            "triples",
            "hr",
            "bb",
            "so",
            "avg",
            "obp",
            "slg",
            "ops",
            "iso",
            "babip",
            "bbe",
            "avg_exit_velo",
        ]  # fmt: skip
    ]
)

with st.expander("Which numbers are validated against Baseball Savant?", expanded=True):
    st.markdown(
        """
**✓ Validated** (scripts/validation/compare_savant.py, every hitter Savant lists for 2026, 246 players;
see docs/savant-validation.md):

- **PA, K%, BB%**: exact match for all 246.
- **wOBA**: mean absolute difference .0010 (ours follow Savant's leaderboard convention: reaching on an error
  or fielder's choice is an out).
- **xwOBA**: mean absolute difference .0009. Savant additionally adjusts some weak contact for sprint speed,
  which the public CSV can't reproduce, so expect gaps under .005 for very fast or slow runners.

**Not validated against Savant**: barrel%, hard-hit%, exit velocity, the slash line and counting stats. They come
from the same Statcast pitch data with the standard definitions (barrel = Savant's `launch_speed_angle` 6;
hard-hit = exit velocity ≥ 95 mph; both per batted-ball event) but haven't been compared player by player.
"""
    )
