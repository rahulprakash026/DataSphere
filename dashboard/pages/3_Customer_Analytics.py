"""Page 4: Customer Analytics — Top Customers, Repeat Behavior, Segmentation & City Distribution."""

from __future__ import annotations

import sys
from pathlib import Path

import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dashboard.components.ui import (
    get_service,
    inject_theme,
    load_cached_mapreduce,
    load_cached_tables,
    render_hero,
    render_kpi,
    render_sidebar_filters,
    render_source_badge,
    style_fig,
)

st.set_page_config(page_title="Customer Analytics", page_icon="👥", layout="wide")
inject_theme()
render_hero("Customer Analytics", "Customer segmentation, repeat purchasing, top spenders & geographic distribution")

svc = get_service()
tables = load_cached_tables()
mr_outputs = load_cached_mapreduce()
customers = tables["customers"]

start_date, end_date, sel_cats, sel_cities = render_sidebar_filters(tables["orders"], tables["products"])
f_orders, _, _ = svc.filter_data(
    tables["orders"], tables["order_items"], tables["payments"],
    start_date, end_date, sel_cats, sel_cities,
)

render_source_badge("Backed by MapReduce CustomerFrequencyJob & customers.csv")

comp = f_orders[f_orders["order_status"] == "Completed"]
cust_stats = (
    comp.groupby("customer_id", as_index=False)
    .agg(completed_orders=("order_id", "count"), total_spent=("total_amount", "sum"))
    .merge(customers[["customer_id", "full_name", "city", "country", "loyalty_tier"]], on="customer_id", how="left")
)

def _segment(row):
    if row["total_spent"] >= 5000 or row["completed_orders"] >= 12:
        return "VIP"
    if row["total_spent"] >= 2000 or row["completed_orders"] >= 6:
        return "Loyal"
    if row["completed_orders"] >= 2:
        return "Repeat"
    return "One-Time"

cust_stats["segment"] = cust_stats.apply(_segment, axis=1) if not cust_stats.empty else []

repeat_count = int((cust_stats["completed_orders"] >= 2).sum()) if not cust_stats.empty else 0
repeat_pct = (repeat_count / len(cust_stats) * 100) if len(cust_stats) else 0.0

c1, c2, c3 = st.columns(3)
with c1:
    render_kpi("Active Customers", f"{len(cust_stats):,}", "With ≥ 1 completed order")
with c2:
    render_kpi("Repeat Customers", f"{repeat_count:,}", f"{repeat_pct:.1f}% repeat rate")
with c3:
    avg_clv = cust_stats["total_spent"].mean() if not cust_stats.empty else 0.0
    render_kpi("Avg Lifetime Spend", f"${avg_clv:,.2f}", "Completed orders basis")

col1, col2 = st.columns(2)
with col1:
    seg_df = cust_stats.groupby("segment", as_index=False).agg(customers=("customer_id", "count"), revenue=("total_spent", "sum"))
    fig_seg = px.pie(seg_df, names="segment", values="customers", hole=0.45, title="Customer Segmentation (RFM Spend/Frequency)")
    st.plotly_chart(style_fig(fig_seg, 360), use_container_width=True)

with col2:
    freq_df = cust_stats["completed_orders"].clip(upper=15).value_counts().sort_index().reset_index()
    freq_df.columns = ["order_count", "customers"]
    fig_freq = px.bar(
        freq_df,
        x="order_count",
        y="customers",
        title="Customer Purchase Frequency Distribution (15+ capped)",
        labels={"order_count": "Completed Orders", "customers": "Customers"},
    )
    st.plotly_chart(style_fig(fig_freq, 360), use_container_width=True)

city_cust = (
    cust_stats.groupby(["city", "country"], as_index=False)
    .agg(customers=("customer_id", "count"), revenue=("total_spent", "sum"))
    .sort_values("customers", ascending=False)
)
fig_city = px.bar(
    city_cust.head(15),
    x="city",
    y="customers",
    color="country",
    title="City-wise Active Customer Distribution (Top 15 Cities)",
    labels={"city": "City", "customers": "Active Customers"},
)
st.plotly_chart(style_fig(fig_city, 360), use_container_width=True)

st.subheader("Top 20 Customers by Completed Spend")
st.dataframe(cust_stats.sort_values("total_spent", ascending=False).head(20), use_container_width=True)

if "customer_frequency" in mr_outputs:
    with st.expander("View Direct MapReduce CustomerFrequencyJob Sample (Top 50)"):
        st.dataframe(mr_outputs["customer_frequency"].sort_values("completed_spend", ascending=False).head(50), use_container_width=True)
