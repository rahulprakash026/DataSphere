"""Page 3: Product Analytics — Top 10, Least-Selling, Category Distribution & Performance."""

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

st.set_page_config(page_title="Product Analytics", page_icon="📦", layout="wide")
inject_theme()
render_hero("Product Analytics", "Top-selling products, least-selling SKUs, category share & rating performance")

svc = get_service()
tables = load_cached_tables()
mr_outputs = load_cached_mapreduce()
products = tables["products"]
reviews = tables["reviews"]

start_date, end_date, sel_cats, sel_cities = render_sidebar_filters(tables["orders"], products)
f_orders, f_items, _ = svc.filter_data(
    tables["orders"], tables["order_items"], tables["payments"],
    start_date, end_date, sel_cats, sel_cities,
)

render_source_badge("Powered by MapReduce ProductSalesJob & TopSellingProductsJob + live cross-filters")

prod_perf = (
    f_items.groupby(["product_id", "product_name", "category"], as_index=False)
    .agg(units_sold=("quantity", "sum"), revenue=("line_total", "sum"), orders=("order_id", "nunique"))
)
rev_agg = reviews.groupby("product_id", as_index=False).agg(avg_rating=("rating", "mean"), review_count=("review_id", "count"))
prod_perf = prod_perf.merge(rev_agg, on="product_id", how="left")

c1, c2, c3 = st.columns(3)
with c1:
    render_kpi("Active SKUs Sold", f"{len(prod_perf):,}", f"Out of {len(products):,} catalog SKUs")
with c2:
    top_prod = prod_perf.sort_values("revenue", ascending=False).iloc[0] if not prod_perf.empty else None
    render_kpi("Top Product Revenue", f"${top_prod['revenue']:,.2f}" if top_prod is not None else "$0", top_prod["product_id"] if top_prod is not None else "")
with c3:
    avg_rat = prod_perf["avg_rating"].mean() if not prod_perf.empty else 0.0
    render_kpi("Avg Product Rating", f"{avg_rat:.2f} / 5.0", f"{len(reviews):,} verified reviews")

col1, col2 = st.columns(2)
with col1:
    top10 = prod_perf.sort_values("revenue", ascending=False).head(10).sort_values("revenue", ascending=True)
    fig_top = px.bar(
        top10,
        x="revenue",
        y="product_name",
        color="category",
        orientation="h",
        title="Top 10 Selling Products (by Revenue)",
        labels={"revenue": "Revenue ($)", "product_name": "Product"},
    )
    st.plotly_chart(style_fig(fig_top, 420), use_container_width=True)

with col2:
    bottom10 = prod_perf.sort_values("revenue", ascending=True).head(10)
    fig_bot = px.bar(
        bottom10,
        x="revenue",
        y="product_name",
        color="category",
        orientation="h",
        title="Bottom 10 Least-Selling Products (by Revenue)",
        labels={"revenue": "Revenue ($)", "product_name": "Product"},
    )
    st.plotly_chart(style_fig(fig_bot, 420), use_container_width=True)

col3, col4 = st.columns(2)
with col3:
    cat_dist = prod_perf.groupby("category", as_index=False).agg(skus=("product_id", "count"), revenue=("revenue", "sum"))
    fig_pie = px.pie(cat_dist, names="category", values="revenue", hole=0.45, title="Category Revenue Share")
    st.plotly_chart(style_fig(fig_pie, 360), use_container_width=True)

with col4:
    sample_perf = prod_perf.dropna(subset=["avg_rating"]).head(400)
    fig_scat = px.scatter(
        sample_perf,
        x="units_sold",
        y="revenue",
        color="category",
        size="avg_rating",
        hover_data=["product_name", "avg_rating"],
        title="Product Performance: Units Sold vs Revenue",
        labels={"units_sold": "Units Sold", "revenue": "Revenue ($)"},
    )
    st.plotly_chart(style_fig(fig_scat, 360), use_container_width=True)

st.subheader("Full Product Performance Table")
st.dataframe(prod_perf.sort_values("revenue", ascending=False).head(100), use_container_width=True)

if "top_selling_products" in mr_outputs:
    with st.expander("View Direct MapReduce TopSellingProductsJob (Top 20)"):
        st.dataframe(mr_outputs["top_selling_products"], use_container_width=True)
