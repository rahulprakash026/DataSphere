"""Shared styling, KPI cards, Plotly theming, cached data loader, and global sidebar filters."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import List, Tuple

import pandas as pd
import plotly.io as pio
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from backend.services.analytics_service import AnalyticsService
from backend.services.health_service import check_all_services

PALETTE = ["#2563EB", "#0EA5E9", "#10B981", "#F59E0B", "#8B5CF6", "#EC4899", "#14B8A6", "#F97316"]


def inject_theme() -> None:
    st.markdown(
        """
        <style>
        .main .block-container {
            padding-top: 1.4rem;
            padding-bottom: 2rem;
            max-width: 1400px;
        }
        .kpi-card {
            background: linear-gradient(135deg, rgba(37, 99, 235, 0.08), rgba(14, 165, 233, 0.04));
            border: 1px solid rgba(148, 163, 184, 0.28);
            border-radius: 14px;
            padding: 1rem 1.15rem;
            margin-bottom: 0.65rem;
        }
        .kpi-label {
            font-size: 0.78rem;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            opacity: 0.75;
            margin-bottom: 0.25rem;
        }
        .kpi-value {
            font-size: 1.65rem;
            font-weight: 700;
            line-height: 1.2;
        }
        .kpi-sub {
            font-size: 0.80rem;
            opacity: 0.75;
            margin-top: 0.25rem;
        }
        .source-badge {
            display: inline-block;
            padding: 0.2rem 0.6rem;
            border-radius: 999px;
            font-size: 0.75rem;
            font-weight: 600;
            background: rgba(16, 185, 129, 0.14);
            color: #059669;
            border: 1px solid rgba(16, 185, 129, 0.35);
            margin-bottom: 0.75rem;
        }
        .source-badge.warn {
            background: rgba(245, 158, 11, 0.14);
            color: #B45309;
            border: 1px solid rgba(245, 158, 11, 0.35);
        }
        .hero-header {
            padding: 1.2rem 1.5rem;
            border-radius: 16px;
            background: linear-gradient(120deg, #0F172A 0%, #1E3A8A 60%, #0284C7 100%);
            color: #F8FAFC;
            margin-bottom: 1.15rem;
        }
        .hero-header h1 {
            margin: 0;
            font-size: 1.65rem;
            font-weight: 700;
            color: #FFFFFF;
        }
        .hero-header p {
            margin: 0.3rem 0 0 0;
            font-size: 0.92rem;
            color: #E2E8F0;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )
    pio.templates.default = "plotly_white"


def render_hero(title: str, subtitle: str) -> None:
    st.markdown(
        f"""
        <div class="hero-header">
            <h1>{title}</h1>
            <p>{subtitle}</p>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_kpi(label: str, value: str, subtitle: str = "") -> None:
    sub_html = f'<div class="kpi-sub">{subtitle}</div>' if subtitle else ""
    st.markdown(
        f"""
        <div class="kpi-card">
            <div class="kpi-label">{label}</div>
            <div class="kpi-value">{value}</div>
            {sub_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_source_badge(text: str, warn: bool = False) -> None:
    cls = "source-badge warn" if warn else "source-badge"
    st.markdown(f'<span class="{cls}">{text}</span>', unsafe_allow_html=True)


@st.cache_resource
def get_service() -> AnalyticsService:
    return AnalyticsService()


@st.cache_data(ttl=300)
def load_cached_tables():
    svc = get_service()
    return svc.load_raw_tables()


@st.cache_data(ttl=120)
def load_cached_mapreduce():
    svc = get_service()
    return svc.load_mapreduce_outputs()


@st.cache_data(ttl=30)
def load_cached_health():
    return check_all_services()


def render_sidebar_status() -> None:
    st.sidebar.markdown("### Service Status")
    for info in load_cached_health():
        connected = info["status"] == "CONNECTED"
        icon = "🟢" if connected else "🔴"
        label = info["service"].replace("Apache ", "").replace("Hadoop ", "")
        short_status = "CONNECTED" if connected else "DISCONNECTED"
        lat = f" ({info['latency_ms']} ms)" if connected and info["latency_ms"] is not None else ""
        st.sidebar.caption(f"{icon} **{label}** — `{short_status}`{lat}")


def render_sidebar_filters(
    orders: pd.DataFrame, products: pd.DataFrame
) -> Tuple[pd.Timestamp, pd.Timestamp, List[str], List[str]]:
    st.sidebar.markdown("## Filters")
    min_date = orders["order_date"].min().date()
    max_date = orders["order_date"].max().date()

    date_range = st.sidebar.date_input(
        "Order Date Range",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )
    if isinstance(date_range, (list, tuple)) and len(date_range) == 2:
        start_date, end_date = date_range[0], date_range[1]
    else:
        start_date, end_date = min_date, max_date

    all_categories = sorted(products["category"].dropna().unique().tolist())
    selected_categories = st.sidebar.multiselect("Product Categories", all_categories, default=[])

    all_cities = sorted(orders["city"].dropna().unique().tolist())
    selected_cities = st.sidebar.multiselect("Cities", all_cities, default=[])

    st.sidebar.markdown("---")
    render_sidebar_status()
    st.sidebar.markdown("---")
    st.sidebar.caption("Platform Stack: HDFS • MapReduce (Java) • Hive • HBase • Cassandra")
    return pd.Timestamp(start_date), pd.Timestamp(end_date), selected_categories, selected_cities


def style_fig(fig, height: int = 380):
    fig.update_layout(
        height=height,
        margin=dict(l=20, r=20, t=42, b=20),
        font=dict(family="Inter, -apple-system, BlinkMacSystemFont, sans-serif", size=12),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        colorway=PALETTE,
    )
    return fig
