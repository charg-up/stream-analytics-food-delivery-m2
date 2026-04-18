"""
dashboard.py — Live Streamlit Dashboard for Group 10 · Milestone 2
==================================================================

Reads Parquet "gold" tables from Azure Blob Storage and renders live views
for the 5 use cases with 10-second auto-refresh.

Usage:
    pip install streamlit pandas plotly adlfs pyarrow
    export AZURE_STORAGE_ACCOUNT=iesstsabbadbab
    export AZURE_STORAGE_KEY='<storage-key>'
    streamlit run dashboard.py
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import pandas as pd
import plotly.express as px
import streamlit as st

# ─── Config ──────────────────────────────────────────────────────────────
STORAGE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT", "iesstsabbadbab")
STORAGE_KEY     = os.getenv("AZURE_STORAGE_KEY", "")
CONTAINER       = os.getenv("AZURE_CONTAINER", "group-10-order")
REFRESH_SEC     = 10

st.set_page_config(
    page_title="Group 10 · Food Delivery Live",
    page_icon="🍕",
    layout="wide",
)

st.markdown(f"<meta http-equiv='refresh' content='{REFRESH_SEC}'>",
            unsafe_allow_html=True)


# ─── Azure Blob filesystem (cached once per session) ─────────────────────
@st.cache_resource
def get_fs():
    import adlfs
    return adlfs.AzureBlobFileSystem(
        account_name=STORAGE_ACCOUNT,
        account_key=STORAGE_KEY,
    )


# ─── Data loading ────────────────────────────────────────────────────────
@st.cache_data(ttl=REFRESH_SEC)
def load_parquet(sub_path: str) -> pd.DataFrame:
    """Load all .parquet files from a directory, skipping _spark_metadata/."""
    if not STORAGE_KEY:
        return pd.DataFrame()
    try:
        fs = get_fs()
        base = f"{CONTAINER}/gold/{sub_path}"

        # List only actual .parquet files (skip _spark_metadata/ and other noise)
        parquet_files = [
            f for f in fs.ls(base)
            if f.endswith(".parquet")
        ]

        if not parquet_files:
            return pd.DataFrame()

        # Read each parquet and concat
        dfs = []
        for pf in parquet_files:
            with fs.open(pf, "rb") as fh:
                dfs.append(pd.read_parquet(fh))

        return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()

    except Exception as e:
        st.sidebar.error(f"⚠️ {sub_path}: {type(e).__name__}: {str(e)[:200]}")
        return pd.DataFrame()


def last_n_minutes(df: pd.DataFrame, col: str, minutes: int = 30) -> pd.DataFrame:
    if df.empty or col not in df.columns:
        return df
    df = df.copy()
    df[col] = pd.to_datetime(df[col])
    cutoff = pd.Timestamp.utcnow().tz_localize(None) - timedelta(minutes=minutes)
    if df[col].dt.tz is not None:
        df[col] = df[col].dt.tz_localize(None)
    return df[df[col] >= cutoff]


# ─── Header ──────────────────────────────────────────────────────────────
left, right = st.columns([5, 1])
with left:
    st.title("🍕 Real-Time Food Delivery · Live Dashboard")
    st.caption("Group 10 · BBADBA B · Milestone 2")
with right:
    st.metric("Refreshed", datetime.now().strftime("%H:%M:%S"))

if not STORAGE_KEY:
    st.error("⚠️ AZURE_STORAGE_KEY missing. Export it before running streamlit.")
    st.code(
        "export AZURE_STORAGE_ACCOUNT=iesstsabbadbab\n"
        "export AZURE_STORAGE_KEY='<your-storage-key>'\n"
        "streamlit run dashboard.py",
        language="bash",
    )
    st.stop()

st.divider()

# ─── Top KPI row ─────────────────────────────────────────────────────────
uc1 = last_n_minutes(load_parquet("uc1_orders_by_zone"), "window_start", 30)

k1, k2, k3, k4 = st.columns(4)
total_orders = int(uc1["orders_count"].sum()) if not uc1.empty else 0
total_gmv    = float(uc1["gmv"].sum()) if not uc1.empty and "gmv" in uc1.columns else 0.0
avg_ord      = float(uc1["avg_order_value"].mean()) if not uc1.empty and "avg_order_value" in uc1.columns else 0.0
active_zones = uc1["zone_id"].nunique() if not uc1.empty else 0

k1.metric("Orders (30 min)", f"{total_orders:,}")
k2.metric("GMV (30 min)",    f"€{total_gmv:,.0f}")
k3.metric("Avg order value", f"€{avg_ord:,.2f}")
k4.metric("Active zones",    f"{active_zones}")

# ─── UC1 ─────────────────────────────────────────────────────────────────
st.subheader("📊 UC1 · Orders & Revenue per Zone")
if uc1.empty:
    st.info("⏳ Waiting for pipeline data (2-3 min for first windows to close).")
else:
    c1, c2 = st.columns(2)
    with c1:
        agg = (uc1.groupby("zone_id", as_index=False)["orders_count"].sum()
                  .sort_values("orders_count", ascending=False))
        fig = px.bar(agg, x="zone_id", y="orders_count",
                     title="Orders per zone (last 30 min)",
                     color_discrete_sequence=["#E85D04"])
        fig.update_layout(showlegend=False)
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        ts = uc1.groupby("window_start", as_index=False)["orders_count"].sum()
        fig = px.line(ts, x="window_start", y="orders_count",
                      title="Orders over time", markers=True,
                      color_discrete_sequence=["#7209B7"])
        st.plotly_chart(fig, use_container_width=True)

# ─── UC2 ─────────────────────────────────────────────────────────────────
st.subheader("⚖️ UC2 · Courier Supply vs. Demand Imbalance (stream-stream join)")
uc2 = last_n_minutes(load_parquet("uc2_imbalance"), "window_start", 30)

if uc2.empty:
    st.info("⏳ Waiting for stream-stream join data…")
else:
    latest_win = uc2["window_start"].max()
    snap = (uc2[uc2["window_start"] == latest_win]
            .sort_values("imbalance_ratio", ascending=False, na_position="last"))
    c1, c2 = st.columns([2, 3])
    with c1:
        st.caption(f"Snapshot · window ending {latest_win}")
        display_df = snap[["zone_id", "pending_orders", "available_couriers", "imbalance_ratio"]].copy()
        if not display_df.empty and display_df["imbalance_ratio"].notna().any():
            st.dataframe(
                display_df.style.background_gradient(
                    subset=["imbalance_ratio"], cmap="Reds"),
                use_container_width=True, height=320)
        else:
            st.dataframe(display_df, use_container_width=True, height=320)
    with c2:
        melt = snap.melt(id_vars="zone_id",
                         value_vars=["pending_orders", "available_couriers"],
                         var_name="metric", value_name="count")
        fig = px.bar(melt, x="zone_id", y="count", color="metric",
                     barmode="group",
                     title=f"Pending orders vs available couriers — {latest_win}",
                     color_discrete_map={"pending_orders": "#E85D04",
                                         "available_couriers": "#2A9D8F"})
        st.plotly_chart(fig, use_container_width=True)

# ─── UC3 ─────────────────────────────────────────────────────────────────
st.subheader("⏱️ UC3 · Delivery SLA Monitoring")
uc3 = load_parquet("uc3_sla")

if uc3.empty:
    st.info("⏳ Waiting for delivered orders…")
else:
    uc3 = uc3.sort_values("delivered_at", ascending=False).head(500)
    c1, c2 = st.columns([1, 2])
    with c1:
        breach_rate = uc3["sla_breach"].mean() * 100 if "sla_breach" in uc3.columns else 0
        st.metric("SLA breach rate", f"{breach_rate:.1f}%")
        st.metric("Avg delivery time", f"{uc3['delivery_minutes'].mean():.1f} min")
        st.metric("Max delivery time", f"{uc3['delivery_minutes'].max():.1f} min")
    with c2:
        fig = px.histogram(uc3, x="delivery_minutes", nbins=30,
                           title="Delivery-time distribution",
                           color_discrete_sequence=["#2A9D8F"])
        fig.add_vline(x=45, line_dash="dash", line_color="red",
                      annotation_text="SLA 45 min")
        st.plotly_chart(fig, use_container_width=True)

# ─── UC4 ─────────────────────────────────────────────────────────────────
st.subheader("🚨 UC4 · Anomaly Detection")
uc4 = load_parquet("uc4_anomalies")

if uc4.empty:
    st.success("✅ No anomalies detected.")
else:
    uc4 = uc4.sort_values("window_start", ascending=False).head(100)
    by_type = uc4["anomaly_type"].value_counts().reset_index()
    by_type.columns = ["anomaly_type", "count"]

    c1, c2 = st.columns([1, 2])
    with c1:
        fig = px.pie(by_type, values="count", names="anomaly_type",
                     title="Anomaly mix",
                     color_discrete_sequence=px.colors.sequential.Reds_r)
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        st.dataframe(uc4, use_container_width=True, height=320)

# ─── UC5 ─────────────────────────────────────────────────────────────────
st.subheader("📈 UC5 · Cancellation Rate (5-min sliding)")
uc5 = last_n_minutes(load_parquet("uc5_cancel_rate"), "window_start", 30)

if uc5.empty:
    st.info("⏳ Waiting for cancellation data…")
else:
    overall = (uc5.groupby("window_start", as_index=False)
                  .agg(created=("created", "sum"),
                       cancelled=("cancelled", "sum")))
    overall["total"] = overall["created"] + overall["cancelled"]
    overall["cancel_rate"] = overall["cancelled"] / overall["total"].replace(0, 1)

    fig = px.line(overall, x="window_start", y="cancel_rate",
                  title="Cancellation rate (platform-wide)",
                  markers=True, color_discrete_sequence=["#D00000"])
    fig.add_hline(y=0.15, line_dash="dash", line_color="red",
                  annotation_text="Threshold 15%")
    fig.update_layout(yaxis_tickformat=".0%")
    st.plotly_chart(fig, use_container_width=True)

    alerts = uc5[uc5["spike_alert"]] if "spike_alert" in uc5.columns else pd.DataFrame()
    if not alerts.empty:
        st.error(f"🚨 {len(alerts)} zone-window(s) above threshold in last 30 min")
        st.dataframe(alerts.sort_values("window_start", ascending=False),
                     use_container_width=True, height=220)

st.divider()
st.caption(
    f"Reading from Azure Blob Storage · `{STORAGE_ACCOUNT}/{CONTAINER}/gold/*` · "
    f"Auto-refresh every {REFRESH_SEC}s"
)
