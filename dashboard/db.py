"""The dashboard's only door to PostgreSQL: one read-only connection, and cached query results.

Two Streamlit caches, two jobs:
- st.cache_resource keeps ONE connection per server process, shared by every browser session. Opening a
  PostgreSQL connection costs a few milliseconds and a server process; a fresh one per rerun would waste both.
- st.cache_data keeps query RESULTS, keyed by the SQL and its parameters, for as long as the data can change:
    MARTS_TTL   1 hour   the marts are rebuilt once a day by the 10:00 UTC Airflow run
    HEALTH_TTL  1 minute pipeline status and quality results change a few times a day, but should look current
    STREAM_TTL  10 s     a replay writes a velocity window every few seconds
  A cached result is a copy: pages may sort or filter it without touching the cache.

Read-only twice over: the role (dashboard_reader) can only SELECT, and every session starts with
default_transaction_read_only=on, so even a coding mistake here can't change data.
"""

import os

import pandas as pd
import psycopg
import streamlit as st
from psycopg.types.numeric import FloatLoader

DSN = os.environ.get("DASHBOARD_DATABASE_URL", "postgresql://dashboard_reader:dashboard@localhost:5432/statcast")
MARTS_TTL = 3600
HEALTH_TTL = 60
STREAM_TTL = 10


@st.cache_resource(show_spinner=False)
def connection() -> psycopg.Connection:
    conn = psycopg.connect(
        DSN, autocommit=True, options="-c default_transaction_read_only=on", application_name="statcast-dashboard"
    )
    # numeric -> float: the marts round in SQL (avg_velo numeric(…,1), woba 3 places), and floats are what
    # pandas, Altair and st.dataframe format; Decimal objects would arrive as untyped "object" columns.
    conn.adapters.register_loader("numeric", FloatLoader)
    return conn


def run(sql: str, params: tuple | None = None) -> pd.DataFrame:
    conn = connection()
    if conn.closed or conn.broken:  # PostgreSQL restarted since the connection was cached
        connection.clear()
        conn = connection()
    with conn.cursor() as cur:
        cur.execute(sql, params)
        columns = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=columns)


@st.cache_data(ttl=MARTS_TTL, show_spinner=False)
def marts(sql: str, params: tuple | None = None) -> pd.DataFrame:
    return run(sql, params)


@st.cache_data(ttl=HEALTH_TTL, show_spinner=False)
def health(sql: str, params: tuple | None = None) -> pd.DataFrame:
    return run(sql, params)


@st.cache_data(ttl=STREAM_TTL, show_spinner=False)
def stream(sql: str, params: tuple | None = None) -> pd.DataFrame:
    return run(sql, params)
