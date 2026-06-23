"""Live data-quality dashboard.

Run:  streamlit run pipeline/dashboard.py --server.port 8520
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# Streamlit runs this file as a standalone script, so make the package importable.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.config import METRICS_DB  # noqa: E402
from pipeline import metrics  # noqa: E402

st.set_page_config(page_title="Streaming DQ Pipeline", page_icon="📡", layout="wide")


def _read(sql: str) -> pd.DataFrame:
    conn = metrics.connect(METRICS_DB)
    try:
        metrics.init_db(conn)
        return pd.read_sql(sql, conn)
    finally:
        conn.close()


st.title("📡 Streaming Data-Quality Pipeline")
st.caption("Kafka (Redpanda) → Pandera validation → clean / DLQ sink · live metrics")

with st.sidebar:
    st.header("Controls")
    auto = st.checkbox("Auto-refresh", value=True)
    every = st.slider("Refresh every (s)", 1, 10, 2)
    window = st.slider("Time window (min)", 1, 60, 10)
    st.markdown("Run producer & consumer in separate terminals, then watch this update.")

cutoff = time.time() - window * 60
batches = _read(
    f"SELECT * FROM batch_metrics WHERE ts >= {cutoff} ORDER BY ts"
)
fails = _read(f"SELECT * FROM check_failures WHERE ts >= {cutoff}")
alerts = _read("SELECT * FROM alerts ORDER BY ts DESC LIMIT 25")
violations = _read("SELECT * FROM violations ORDER BY ts DESC LIMIT 50")

if batches.empty:
    st.info("No data yet in the selected window. Start the producer and consumer.")
else:
    total = int(batches["n_total"].sum())
    passed = int(batches["n_passed"].sum())
    failed = int(batches["n_failed"].sum())
    pass_rate = passed / total if total else 0.0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Records processed", f"{total:,}")
    c2.metric("Pass rate", f"{pass_rate:.1%}")
    c3.metric("Failed records", f"{failed:,}")
    c4.metric("Active alerts (window)", int((alerts["ts"] >= cutoff).sum()) if not alerts.empty else 0)

    batches = batches.copy()
    batches["time"] = pd.to_datetime(batches["ts"], unit="s")
    batches["pass_rate"] = batches["n_passed"] / batches["n_total"].clip(lower=1)

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Pass rate over time")
        fig = px.line(batches, x="time", y="pass_rate", markers=True)
        fig.update_yaxes(range=[0, 1], tickformat=".0%")
        fig.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=300)
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Throughput (records / batch)")
        fig2 = px.bar(
            batches, x="time", y=["n_passed", "n_failed"],
            color_discrete_map={"n_passed": "#2ca02c", "n_failed": "#d62728"},
        )
        fig2.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=260, legend_title="")
        st.plotly_chart(fig2, use_container_width=True)

    with right:
        st.subheader("Failures by check")
        if fails.empty:
            st.success("No check failures in window 🎉")
        else:
            agg = fails.groupby("label")["count"].sum().sort_values().reset_index()
            figf = px.bar(agg, x="count", y="label", orientation="h")
            figf.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=580, yaxis_title="")
            st.plotly_chart(figf, use_container_width=True)

    st.subheader("🚨 Recent alerts")
    if alerts.empty:
        st.write("None.")
    else:
        a = alerts.copy()
        a["time"] = pd.to_datetime(a["ts"], unit="s")
        st.dataframe(
            a[["time", "severity", "message"]], use_container_width=True, hide_index=True
        )

    st.subheader("🧾 Recent violations (DLQ)")
    if violations.empty:
        st.write("None.")
    else:
        v = violations.copy()
        v["time"] = pd.to_datetime(v["ts"], unit="s")
        st.dataframe(
            v[["time", "vehicle_id", "errors", "payload"]],
            use_container_width=True, hide_index=True,
        )

if auto:
    time.sleep(every)
    st.rerun()
