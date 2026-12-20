"""Page 1: Executive Overview — E-Commerce Big Data Analytics Platform."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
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

st.set_page_config(
    page_title="E-Commerce Big Data Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

inject_theme()
render_hero(
    "E-Commerce Big Data Analytics Platform",
    "End-to-end distributed analytics powered by Hadoop HDFS, Java MapReduce, Apache Hive, Apache HBase & Apache Cassandra",
)

svc = get_service()
tables = load_cached_tables()
mr_outputs = load_cached_mapreduce()

orders = tables["orders"]
order_items = tables["order_items"]
payments = tables["payments"]
customers = tables["customers"]
products = tables["products"]

start_date, end_date, sel_cats, sel_cities = render_sidebar_filters(orders, products)
f_orders, f_items, f_payments = svc.filter_data(
    orders, order_items, payments, start_date, end_date, sel_cats, sel_cities
)

is_unfiltered = (
    start_date == orders["order_date"].min()
    and end_date == orders["order_date"].max()
    and not sel_cats
    and not sel_cities
)

if is_unfiltered and "total_sales" in mr_outputs:
    render_source_badge("Source: Verified Hadoop MapReduce Output (TotalSalesJob / MonthlySalesJob)")
    ts_df = mr_outputs["total_sales"].set_index("metric")
    total_orders = int(ts_df.loc["ALL_ORDERS", "order_count"])
    completed_orders = int(ts_df.loc["COMPLETED_ORDERS", "order_count"])
    completed_rev = float(ts_df.loc["COMPLETED_ORDERS", "total_revenue"])
    aov = float(ts_df.loc["COMPLETED_ORDERS", "avg_order_value"])
else:
    render_source_badge("Source: Filtered Dataset Slice (Dynamic Cross-Filter)", warn=True)
    completed_df = f_orders[f_orders["order_status"] == "Completed"]
    total_orders = len(f_orders)
    completed_orders = len(completed_df)
    completed_rev = float(completed_df["total_amount"].sum())
    aov = float(completed_df["total_amount"].mean()) if completed_orders else 0.0

# Compute YoY sales growth across completed orders in the filtered range
comp_orders = f_orders[f_orders["order_status"] == "Completed"].copy()
comp_orders["year"] = comp_orders["order_date"].dt.year
yearly = comp_orders.groupby("year")["total_amount"].sum().sort_index()
full_years = [y for y in yearly.index if y < 2026]
if len(full_years) >= 2 and yearly[full_years[-2]] > 0:
    yoy_growth = ((yearly[full_years[-1]] - yearly[full_years[-2]]) / yearly[full_years[-2]]) * 100.0
    growth_label = f"{yoy_growth:+.1f}% ({full_years[-2]}→{full_years[-1]})"
elif len(yearly) >= 2 and yearly.iloc[-2] > 0:
    yoy_growth = ((yearly.iloc[-1] - yearly.iloc[-2]) / yearly.iloc[-2]) * 100.0
    growth_label = f"{yoy_growth:+.1f}% ({yearly.index[-2]}→{yearly.index[-1]})"
else:
    growth_label = "N/A"

# Top KPI row
c1, c2, c3 = st.columns(3)
with c1:
    render_kpi("Completed Revenue", f"${completed_rev:,.2f}", f"Gross orders: ${f_orders['total_amount'].sum():,.2f}")
with c2:
    render_kpi("Total Orders", f"{total_orders:,}", f"Completed: {completed_orders:,} ({(completed_orders / max(total_orders, 1)) * 100:.1f}%)")
with c3:
    render_kpi("Average Order Value", f"${aov:,.2f}", "Completed orders basis")

c4, c5, c6 = st.columns(3)
with c4:
    render_kpi("Total Customers", f"{len(customers):,}", f"Active in selection: {f_orders['customer_id'].nunique():,}")
with c5:
    render_kpi("Total Products", f"{len(products):,}", f"Across {products['category'].nunique()} categories")
with c6:
    render_kpi("Sales Growth (YoY)", growth_label, "Completed revenue comparison")

st.markdown("---")

# Visuals row
col_left, col_right = st.columns([3, 2])
with col_left:
    if is_unfiltered and "monthly_sales" in mr_outputs:
        m_df = mr_outputs["monthly_sales"].sort_values("year_month")
        fig = px.area(
            m_df,
            x="year_month",
            y=["completed_revenue", "gross_revenue"],
            title="Monthly Revenue Trend (MapReduce Output)",
            labels={"year_month": "Month", "value": "Revenue ($)", "variable": "Metric"},
        )
    else:
        tmp = f_orders.copy()
        tmp["year_month"] = tmp["order_date"].dt.to_period("M").astype(str)
        m_df = tmp.groupby("year_month", as_index=False).agg(gross_revenue=("total_amount", "sum"))
        comp_tmp = comp_orders.copy()
        comp_tmp["year_month"] = comp_tmp["order_date"].dt.to_period("M").astype(str)
        mc = comp_tmp.groupby("year_month", as_index=False).agg(completed_revenue=("total_amount", "sum"))
        m_df = m_df.merge(mc, on="year_month", how="left").fillna(0).sort_values("year_month")
        fig = px.area(
            m_df,
            x="year_month",
            y=["completed_revenue", "gross_revenue"],
            title="Monthly Revenue Trend (Filtered)",
            labels={"year_month": "Month", "value": "Revenue ($)", "variable": "Metric"},
        )
    st.plotly_chart(style_fig(fig, 360), use_container_width=True)

with col_right:
    cat_df = (
        f_items.groupby("category", as_index=False)["line_total"]
        .sum()
        .sort_values("line_total", ascending=True)
    )
    fig2 = px.bar(
        cat_df,
        x="line_total",
        y="category",
        orientation="h",
        title="Revenue by Product Category",
        labels={"line_total": "Revenue ($)", "category": "Category"},
    )
    st.plotly_chart(style_fig(fig2, 360), use_container_width=True)

# Top cities preview
st.subheader("Top Cities by Completed Revenue")
if is_unfiltered and "city_revenue" in mr_outputs:
    city_df = mr_outputs["city_revenue"].sort_values("completed_revenue", ascending=False).head(10)
else:
    city_df = (
        comp_orders.groupby(["city", "country"], as_index=False)
        .agg(completed_orders=("order_id", "count"), completed_revenue=("total_amount", "sum"))
        .sort_values("completed_revenue", ascending=False)
        .head(10)
    )
fig3 = px.bar(
    city_df,
    x="city",
    y="completed_revenue",
    color="country",
    title="Top 10 Cities — Completed Revenue",
    labels={"completed_revenue": "Completed Revenue ($)", "city": "City"},
)
st.plotly_chart(style_fig(fig3, 340), use_container_width=True)
