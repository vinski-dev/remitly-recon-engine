import os
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()

st.set_page_config(
    page_title="Remitly Reconciliation Insights",
    page_icon="💸",
    layout="wide",
)


@st.cache_resource
def get_engine():
    user = os.getenv("RECON_AGENT_USER", os.getenv("POSTGRES_USER", "recon_admin"))
    pwd = os.getenv("RECON_AGENT_PASSWORD", os.getenv("POSTGRES_PASSWORD", "change_me_local_dev"))
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "remitly_recon")
    return create_engine(f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}")


@st.cache_data(ttl=30)
def load_dashboard_data():
    engine = get_engine()
    transfers = pd.read_sql("SELECT * FROM marts.fct_transfers", engine)
    breaks = pd.read_sql("SELECT * FROM marts.audit_recon_breaks", engine)
    corridor_health = pd.read_sql(
        "SELECT * FROM marts.mart_corridor_daily_health ORDER BY settled_date_utc ASC",
        engine,
    )
    dlq_count = pd.read_sql("SELECT COUNT(*) AS cnt FROM raw.quarantine_records", engine)["cnt"].iloc[0]
    return transfers, breaks, corridor_health, int(dlq_count)


st.title("💸 Remitly Cross-Border Reconciliation & Ledger Insights")
st.caption("Real-time parity monitoring, tiered anomaly detection, and partner break triage")

transfers_df, breaks_df, health_df, dlq_count = load_dashboard_data()

# --- Top Executive KPI Row ---
settled_df = transfers_df[transfers_df["current_status"] == "completed"]
tier1_df = breaks_df[breaks_df["severity_tier"] == "TIER_1_CRITICAL_BREAK"]
net_variance = breaks_df["principal_variance_usd"].sum()

kpi1, kpi2, kpi3, kpi4 = st.columns(4)
kpi1.metric("Settled Volume (USD)", f"${settled_df['send_amount_usd'].sum():,.2f}", f"{len(settled_df):,} transfers")
kpi2.metric("Tier-1 Critical Breaks", f"{len(tier1_df)}", "Blocks Accounting Close", delta_color="inverse")
kpi3.metric("Net Unreconciled Variance", f"${net_variance:,.2f}", "Tolerance: $0.01", delta_color="inverse")
kpi4.metric("DLQ Quarantined Events", f"{dlq_count}", "Isolated at Ingestion", delta_color="off")

st.divider()

# --- Section 1: Corridor Daily Volume & Spike Detector ---
st.subheader("1. Corridor Daily Volume & Rolling 7-Day Spike Detection")

col_filter, _ = st.columns([1, 3])
corridor_options = sorted(health_df["corridor"].unique())
default_idx = corridor_options.index("USD-PHP") if "USD-PHP" in corridor_options else 0
selected_corridor = col_filter.selectbox(
    "Select Remittance Corridor",
    options=corridor_options,
    index=default_idx,
)

c_df = health_df[health_df["corridor"] == selected_corridor]
spikes = c_df[c_df["is_volume_spike_alert"] == True]  # noqa: E712

fig_vol = go.Figure()
fig_vol.add_trace(
    go.Bar(
        x=c_df["settled_date_utc"],
        y=c_df["daily_volume_usd"],
        name="Daily Settled Volume (USD)",
        marker_color="#2563EB",
    )
)
fig_vol.add_trace(
    go.Scatter(
        x=c_df["settled_date_utc"],
        y=c_df["trailing_7d_avg_volume_usd"],
        name="Trailing 7d Baseline",
        mode="lines+markers",
        line=dict(color="#F59E0B", width=3, dash="dash"),
    )
)
if not spikes.empty:
    fig_vol.add_trace(
        go.Scatter(
            x=spikes["settled_date_utc"],
            y=spikes["daily_volume_usd"],
            name="Spike Alert (>2.5x Baseline)",
            mode="markers",
            marker=dict(color="#DC2626", size=14, symbol="diamond"),
        )
    )

fig_vol.update_layout(
    height=360,
    margin=dict(l=20, r=20, t=30, b=20),
    yaxis_title="Volume (USD)",
    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
)
st.plotly_chart(fig_vol, use_container_width=True)

st.divider()

# --- Section 2: Tiered Reconciliation Break Audit ---
st.subheader("2. Reconciliation Break Classification & Triage Queue")

left_col, right_col = st.columns([1, 2])

with left_col:
    summary_df = (
        breaks_df.groupby(["severity_tier", "reconciliation_status"], as_index=False)
        .agg(break_count=("transfer_id", "count"), variance_usd=("principal_variance_usd", "sum"))
    )
    fig_breaks = px.bar(
        summary_df,
        x="reconciliation_status",
        y="break_count",
        color="severity_tier",
        text="break_count",
        color_discrete_map={
            "TIER_1_CRITICAL_BREAK": "#DC2626",
            "TIER_2_TIMING_EXPLAINED": "#10B981",
        },
        title="Breaks by Root-Cause Category",
    )
    fig_breaks.update_layout(height=360, margin=dict(l=10, r=10, t=40, b=20), xaxis_title="")
    st.plotly_chart(fig_breaks, use_container_width=True)

with right_col:
    tier_filter = st.multiselect(
        "Filter Severity Tier",
        options=sorted(breaks_df["severity_tier"].unique()),
        default=["TIER_1_CRITICAL_BREAK"],
    )
    filtered_breaks = breaks_df[breaks_df["severity_tier"].isin(tier_filter)].sort_values(
        by="principal_variance_usd", key=abs, ascending=False
    )
    st.dataframe(
        filtered_breaks[
            [
                "transfer_id",
                "corridor",
                "payout_partner_id",
                "reconciliation_status",
                "expected_net_principal_usd",
                "actual_net_principal_usd",
                "principal_variance_usd",
                "initiated_at_utc",
                "settled_at_utc",
            ]
        ],
        use_container_width=True,
        height=310,
    )
