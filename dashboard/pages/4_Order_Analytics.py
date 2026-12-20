"""Page 5: Order & Payment Analytics — Order Statuses & Payment Method Breakdown."""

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

st.set_page_config(page_title="Order Analytics", page_icon="🧾", layout="wide")
inject_theme()
render_hero("Order & Payment Analytics", "Order lifecycle statuses, cancellations, refunds & payment method performance")

svc = get_service()
tables = load_cached_tables()
mr_outputs = load_cached_mapreduce()

start_date, end_date, sel_cats, sel_cities = render_sidebar_filters(tables["orders"], tables["products"])
f_orders, _, f_payments = svc.filter_data(
    tables["orders"], tables["order_items"], tables["payments"],
    start_date, end_date, sel_cats, sel_cities,
)

render_source_badge("Backed by MapReduce PaymentMethodJob & orders.csv / payments.csv")

status_counts = f_orders["order_status"].value_counts().to_dict()
c1, c2, c3, c4 = st.columns(4)
with c1:
    render_kpi("Completed Orders", f"{status_counts.get('Completed', 0):,}")
with c2:
    render_kpi("Pending Orders", f"{status_counts.get('Pending', 0):,}")
with c3:
    render_kpi("Cancelled Orders", f"{status_counts.get('Cancelled', 0):,}")
with c4:
    render_kpi("Returned Orders", f"{status_counts.get('Returned', 0):,}")

col1, col2 = st.columns(2)
with col1:
    st_df = f_orders.groupby("order_status", as_index=False).agg(orders=("order_id", "count"), value=("total_amount", "sum"))
    fig_st = px.pie(st_df, names="order_status", values="orders", hole=0.45, title="Order Status Distribution")
    st.plotly_chart(style_fig(fig_st, 360), use_container_width=True)

with col2:
    pm_df = (
        f_payments.groupby("payment_method", as_index=False)
        .agg(tx_count=("payment_id", "count"), amount=("amount", "sum"))
        .sort_values("amount", ascending=False)
    )
    fig_pm = px.bar(
        pm_df,
        x="payment_method",
        y="amount",
        text_auto=".2s",
        title="Payment Volume by Method ($)",
        labels={"payment_method": "Payment Method", "amount": "Total Amount ($)"},
    )
    st.plotly_chart(style_fig(fig_pm, 360), use_container_width=True)

# Payment status stacked breakdown
pstack = f_payments.groupby(["payment_method", "payment_status"], as_index=False).size()
fig_ps = px.bar(
    pstack,
    x="payment_method",
    y="size",
    color="payment_status",
    barmode="stack",
    title="Payment Outcomes by Method (Success / Pending / Failed / Refunded)",
    labels={"payment_method": "Payment Method", "size": "Transactions"},
)
st.plotly_chart(style_fig(fig_ps, 360), use_container_width=True)

if "payment_method" in mr_outputs:
    st.subheader("Verified MapReduce PaymentMethodJob Summary")
    st.dataframe(mr_outputs["payment_method"], use_container_width=True)
