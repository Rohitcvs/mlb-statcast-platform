"""How numbers are shown, never what they are.

The marts store rates as fractions (k_pct 0.258) and round in SQL. Formatting here only changes how a value is
printed, through a pandas Styler: 0.258 prints as 25.8%, a wOBA of 0.398 as .398 (baseball's convention), a speed
as 92.7. The dataframe underneath keeps the mart's value, so clicking a column header in st.dataframe sorts by the
real number, and the tests compare the real number with the mart.
"""

import math

import streamlit as st

PCT_COLUMNS = {
    "usage_pct",
    "whiff_pct",
    "csw_pct",
    "k_pct",
    "bb_pct",
    "k_minus_bb_pct",
    "barrel_pct",
    "hard_hit_pct",
    "barrel_pct_allowed",
    "hard_hit_pct_allowed",
}
RATE3_COLUMNS = {"avg", "obp", "slg", "ops", "iso", "babip", "woba", "xwoba", "woba_allowed", "xwoba_allowed",
                 "xwoba_on_contact"}  # fmt: skip
SPEED_COLUMNS = {"avg_speed", "max_speed", "baseline_speed", "drop_mph", "avg_exit_velo"}
LABELS = {
    "player_name": "Player",
    "pitch_name": "Pitch",
    "pitch_type": "Type",
    "teams": "Team(s)",
    "game_date": "Date",
    "game_pk": "Game",
    "pa": "PA",
    "ab": "AB",
    "h": "H",
    "doubles": "2B",
    "triples": "3B",
    "hr": "HR",
    "bb": "BB",
    "so": "SO",
    "bbe": "BBE",
    "avg_exit_velo": "Avg EV (mph)",
    "ip_display": "IP",
    "batters_faced": "BF",
    "pitches_thrown": "Pitches",
    "pitches": "Pitches",
    "tracked_pitches": "Tracked",
    "usage_pct": "Usage",
    "avg_velo": "Velo (mph)",
    "max_velo": "Max velo",
    "avg_spin": "Spin (rpm)",
    "avg_horizontal_break_in": "H-break (in)",
    "avg_induced_vertical_break_in": "IVB (in)",
    "whiff_pct": "Whiff%",
    "csw_pct": "CSW%",
    "xwoba_on_contact": "xwOBAcon",
    "k_pct": "K%",
    "bb_pct": "BB%",
    "k_minus_bb_pct": "K-BB%",
    "barrel_pct": "Barrel%",
    "hard_hit_pct": "Hard-hit%",
    "barrel_pct_allowed": "Barrel% allowed",
    "hard_hit_pct_allowed": "Hard-hit% allowed",
    "woba": "wOBA",
    "xwoba": "xwOBA",
    "woba_allowed": "wOBA allowed",
    "xwoba_allowed": "xwOBA allowed",
    "fip": "FIP",
    "avg": "AVG",
    "obp": "OBP",
    "slg": "SLG",
    "ops": "OPS",
    "iso": "ISO",
    "babip": "BABIP",
    "window_start": "Window start",
    "window_end": "Window end",
    "first_seen_at": "First seen",
    "avg_speed": "Avg speed",
    "max_speed": "Max speed",
    "baseline_speed": "Baseline",
    "drop_mph": "Drop (mph)",
    "bronze_rows": "Bronze",
    "silver_rows": "Silver (Iceberg)",
    "gold_rows": "Gold",
    "marts_rows": "Marts (all)",
    "recorded_at": "Recorded",
    "run_at": "Run at",
    "check_name": "Check",
}


def _missing(value) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def pct(value) -> str:
    return "–" if _missing(value) else f"{value * 100:.1f}%"


def rate(value) -> str:
    """A rate stat the baseball way: .398, and 1.035 for an OPS over one."""
    if _missing(value):
        return "–"
    text = f"{value:.3f}"
    return text[1:] if text.startswith("0.") else text


def one_decimal(value) -> str:
    return "–" if _missing(value) else f"{value:.1f}"


def table(df, **kwargs) -> None:
    formatters = {}
    for name in df.columns:
        if name in PCT_COLUMNS:
            formatters[name] = pct
        elif name in RATE3_COLUMNS:
            formatters[name] = rate
        elif name in SPEED_COLUMNS:
            formatters[name] = one_decimal
        elif name == "fip":
            formatters[name] = lambda v: "–" if _missing(v) else f"{v:.2f}"
    config = {name: st.column_config.Column(LABELS[name]) for name in df.columns if name in LABELS}
    st.dataframe(df.style.format(formatters), column_config=config, hide_index=True, **kwargs)
