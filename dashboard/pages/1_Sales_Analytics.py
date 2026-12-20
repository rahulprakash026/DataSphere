"""Page 2: Sales Analytics — Daily, Monthly, Yearly Trends & Category Revenue."""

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

st.set_page_config(page_title="Sales Analytics", page_icon="📈", layout="wide")
inject_theme()
render_hero("Sales Analytics", "Daily sales, monthly revenue trends, yearly performance & category mix")

svc = get_service()
tables = load_cached_tables()
mr_outputs = load_cached_mapreduce()
start_date, end_date, sel_cats, sel_cities = render_sidebar_filters(tables["orders"], tables["products"])
f_orders, f_items, f_payments = svc.filter_data(
    tables["orders"], tables["order_items"], tables["payments"],
    start_date, end_date, sel_cats, sel_cities,
)

comp = f_orders[f_orders["order_status"] == "Completed"].copy()
render_source_badge("Backed by orders.csv / order_items.csv & MapReduce MonthlySalesJob")

c1, c2, c3 = st.columns(3)
with c1:
    render_kpi("Gross Order Value", f"${f_orders['total_amount'].sum():,.2f}")
with c2:
    render_kpi("Completed Sales", f"${comp['total_amount'].sum():,.2f}")
with c3:
    render_kpi("Units Sold", f"{int(f_items['quantity'].sum()):,}")

# Daily sales chart
daily = (
    comp.groupby("order_date", as_index=False)
    .agg(revenue=("total_amount", "sum"), orders=("order_id", "count"))
    .sort_values("order_date")
)
daily["rolling_30d"] = daily["revenue"].rolling(30, min_periods=1).mean()
fig_daily = px.line(
    daily,
    x="order_date",
    y=["revenue", "rolling_30d"],
    title="Daily Completed Sales & 30-Day Moving Average",
    labels={"order_date": "Date", "value": "Revenue ($)", "variable": "Series"},
)
st.plotly_chart(style_fig(fig_daily, 360), use_container_width=True)

col1, col2 = st.columns(2)
with col1:
    comp["year_month"] = comp["order_date"].dt.to_period("M").astype(str)
    monthly = comp.groupby("year_month", as_index=False).agg(revenue=("total_amount", "sum"), orders=("order_id", "count"))
    fig_m = px.bar(
        monthly,
        x="year_month",
        y="revenue",
        title="Monthly Completed Revenue",
        labels={"year_month": "Month", "revenue": "Revenue ($)"},
    )
    st.plotly_chart(style_fig(fig_m, 340), use_container_width=True)

with col2:
    comp["year"] = comp["order_date"].dt.year.astype(str)
    yearly = comp.groupby("year", as_index=False).agg(revenue=("total_amount", "sum"), orders=("order_id", "count"))
    fig_y = px.bar(
        yearly,
        x="year",
        y="revenue",
        text_auto=".2s",
        title="Yearly Sales Trends (Completed Orders)",
        labels={"year": "Year", "revenue": "Revenue ($)"},
    )
    st.plotly_chart(style_fig(fig_y, 340), use_container_width=True)

# Revenue by Category
cat_summary = (
    f_items.groupby("category", as_index=False)
    .agg(revenue=("line_total", "sum"), units=("quantity", "sum"), order_lines=("order_item_id", "count"))
    .sort_values("revenue", ascending=False)
)
fig_cat = px.treemap(
    cat_summary,
    path=["category"],
    values="revenue",
    title="Revenue Distribution by Category (Treemap)",
)
st.plotly_chart(style_fig(fig_cat, 380), use_container_width=True)

if "monthly_sales" in mr_outputs:
    with st.expander("View Raw MapReduce MonthlySalesJob Output"):
        st.dataframe(mr_outputs["monthly_sales"], use_container_width=True)
