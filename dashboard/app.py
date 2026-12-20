"""Live dashboard over the pipeline's SQLite output.

  streamlit run dashboard/app.py -- --db data/grid.db
"""

from __future__ import annotations

import argparse
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

ap = argparse.ArgumentParser()
ap.add_argument("--db", default="data/grid.db")
DB = ap.parse_known_args(sys.argv[1:])[0].db

st.set_page_config(page_title="Grid Stream", layout="wide")
st.title("Grid telemetry: live stream")
st.caption("Simulated substation telemetry across ERCOT's eight weather zones. "
           "1-minute event-time windows, exactly-once results.")


def query(sql: str) -> pd.DataFrame:
    if not Path(DB).exists():
        return pd.DataFrame()
    with sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=2) as c:
        return pd.read_sql_query(sql, c)


def sim_time(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%H:%M UTC")


@st.fragment(run_every="2s")
def live():
    m = query("SELECT * FROM pipeline_metrics ORDER BY committed_at DESC LIMIT 1")
    if m.empty:
        st.info(f"Waiting for the processor to write to {DB}. Run `make demo` or `make run`.")
        return
    m = m.iloc[0]
    rate = query("SELECT AVG(events_per_sec) AS r FROM (SELECT events_per_sec FROM pipeline_metrics "
                 "WHERE events_per_sec > 0 ORDER BY committed_at DESC LIMIT 5)").r.iloc[0]
    wm = query("SELECT watermark FROM pipeline_metrics WHERE watermark IS NOT NULL "
               "ORDER BY committed_at DESC LIMIT 1")
    a, b, c, d, e = st.columns(5)
    a.metric("Events processed", f"{int(m.events_processed):,}")
    b.metric("Throughput", f"{(rate or 0):,.0f}/s")
    c.metric("Duplicates dropped", f"{int(m.duplicates_dropped):,}")
    d.metric("Late events", f"{int(m.late_events):,}")
    e.metric("Watermark (sim time)", sim_time(wm.watermark.iloc[0]) if not wm.empty else "starting")

    w = query("SELECT zone, window_start, total_load_mw, min_freq_hz FROM zone_load_1m ORDER BY window_start")
    if w.empty:
        st.info("No windows closed yet (each needs a minute of event time plus the lateness bound).")
        return
    w["time"] = pd.to_datetime(w.window_start, unit="s")
    left, right = st.columns(2)
    left.subheader("Load by zone (MW)")
    left.line_chart(w.pivot(index="time", columns="zone", values="total_load_mw"), height=320)
    right.subheader("Lowest grid frequency per minute (Hz)")
    right.line_chart(w.groupby("time").min_freq_hz.min(), height=320)

    st.subheader("Recent anomalies")
    an = query("SELECT ts, kind, zone, substation, value, score FROM anomalies ORDER BY ts DESC LIMIT 200")
    if an.empty:
        st.caption("None yet.")
    else:
        an["ts"] = pd.to_datetime(an.ts, unit="s")
        counts = an.kind.value_counts().to_dict()
        st.caption(" · ".join(f"{k}: {v}" for k, v in counts.items()) + " (last 200)")
        st.dataframe(an.head(50), hide_index=True, width="stretch")


live()
