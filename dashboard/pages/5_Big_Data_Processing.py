"""Page 6: Big Data Processing — Live Health, HDFS, MapReduce, Hive, HBase & Cassandra Explorer."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from backend.config import settings
from backend.services.health_service import check_all_services
from dashboard.components.ui import get_service, inject_theme, render_hero, render_source_badge

st.set_page_config(page_title="Big Data Processing", page_icon="⚙️", layout="wide")
inject_theme()
render_hero(
    "Big Data Processing & Live Infrastructure",
    "Real-time service connectivity, HDFS storage, Java MapReduce execution status, Hive queries, HBase & Cassandra lookups",
)

svc = get_service()

# ------------------------------------------------------------------
# 1. Live Service Connectivity Status
# ------------------------------------------------------------------
st.subheader("1. Cluster & Database Connectivity")
if st.button("Refresh Health Checks"):
    st.cache_data.clear()

health_rows = check_all_services()
cols = st.columns(len(health_rows))
for col, info in zip(cols, health_rows):
    with col:
        connected = info["status"] == "CONNECTED"
        status_icon = "🟢" if connected else "🔴"
        display_status = "CONNECTED" if connected else "DISCONNECTED"
        st.markdown(f"**{status_icon} {info['service']}**")
        st.caption(f"Endpoint: `{info['endpoint']}`")
        lat = f" • {info['latency_ms']} ms" if connected and info["latency_ms"] is not None else ""
        st.write(f"Status: **{display_status}**{lat}")
        st.caption(info["details"])

st.markdown("---")

# ------------------------------------------------------------------
# 2. HDFS Storage Browser
# ------------------------------------------------------------------
st.subheader("2. Hadoop HDFS Files & Local Staging")
hdfs_live = svc.hdfs.list_files_recursive()
if hdfs_live:
    render_source_badge(f"Source: LIVE WebHDFS ({len(hdfs_live)} files under {settings.hdfs_base_path})")
    st.dataframe(pd.DataFrame(hdfs_live), use_container_width=True)
else:
    render_source_badge("Source: Local HDFS Staging Directory (WebHDFS DISCONNECTED)", warn=True)
    staged = svc.hdfs.list_local_staging()
    st.dataframe(pd.DataFrame(staged), use_container_width=True)

st.markdown("---")

# ------------------------------------------------------------------
# 3. MapReduce Jobs Status & Outputs
# ------------------------------------------------------------------
st.subheader("3. Java MapReduce Jobs (Hadoop 3.x)")
mr_status = svc.get_mapreduce_job_status()
st.dataframe(pd.DataFrame(mr_status), use_container_width=True)

mr_outputs = svc.load_mapreduce_outputs()
if mr_outputs:
    chosen_job = st.selectbox("Inspect MapReduce Output Table", list(mr_outputs.keys()))
    st.dataframe(mr_outputs[chosen_job].head(50), use_container_width=True)

st.markdown("---")

# ------------------------------------------------------------------
# 4. Apache Hive Analytical Query Results
# ------------------------------------------------------------------
st.subheader("4. Apache Hive (`ecommerce_db`) Analytical Preview")
hive_res = svc.get_hive_analytical_preview()
if hive_res["source"] == "live_hive":
    render_source_badge("Source: Live HiveServer2")
else:
    render_source_badge("Source: Local CSV SQL-Equivalent (HiveServer2 offline — start via Docker)", warn=True)
st.dataframe(hive_res["df"], use_container_width=True)

hql_path = settings.hive_queries_dir / "04_analytical_queries.hql"
if hql_path.exists():
    with st.expander("View All 10 HiveQL Analytical Queries (`04_analytical_queries.hql`)"):
        st.code(hql_path.read_text(encoding="utf-8"), language="sql")

st.markdown("---")

# ------------------------------------------------------------------
# 5. Live Apache Cassandra Explorer
# ------------------------------------------------------------------
st.subheader("5. Apache Cassandra (`ecommerce_keyspace`) Live Explorer")
cass_health = svc.cassandra.check_health()
if cass_health["status"] == "CONNECTED":
    render_source_badge("Source: LIVE Apache Cassandra")
    counts = svc.cassandra.get_table_counts()
    if counts:
        ccols = st.columns(len(counts))
        for c, (tname, cnt) in zip(ccols, counts.items()):
            c.metric(tname, f"{cnt:,} rows")

    lookup_tab1, lookup_tab2 = st.tabs(["Customer Orders Lookup", "Product Purchase History"])
    with lookup_tab1:
        cid = st.text_input("Enter Customer ID", value="CUST000001")
        if st.button("Query Cassandra `customer_orders`"):
            rows = svc.cassandra.get_customer_orders(cid.strip(), limit=20)
            if rows:
                st.dataframe(pd.DataFrame(rows), use_container_width=True)
            else:
                st.info(f"No orders found in Cassandra for {cid} (first 10,000 orders ingested by default).")
    with lookup_tab2:
        pid = st.text_input("Enter Product ID", value="PROD00001")
        if st.button("Query Cassandra `product_purchase_history`"):
            rows = svc.cassandra.get_product_purchases(pid.strip(), limit=20)
            if rows:
                st.dataframe(pd.DataFrame(rows), use_container_width=True)
            else:
                st.info(f"No purchases found in Cassandra for {pid}.")
else:
    render_source_badge("Apache Cassandra currently offline", warn=True)
    st.info("Start Cassandra locally or via Docker Compose, then run `python3 cassandra/scripts/cassandra_loader.py`.")

st.markdown("---")

# ------------------------------------------------------------------
# 6. Apache HBase Profile Lookup
# ------------------------------------------------------------------
st.subheader("6. Apache HBase (`ecommerce:customers`, `ecommerce:products`)")
hbase_health = svc.hbase.check_health()
if hbase_health["status"] == "CONNECTED":
    render_source_badge("Source: LIVE Apache HBase (Thrift)")
    h_cid = st.text_input("Lookup Customer in HBase", value="CUST000001", key="hbase_cid")
    if st.button("Fetch HBase Profile"):
        prof = svc.hbase.get_customer(h_cid.strip())
        if prof:
            st.json(prof)
        else:
            st.warning(f"Customer {h_cid} not found in HBase.")
else:
    render_source_badge("Apache HBase Thrift offline (start via Docker Compose)", warn=True)
    st.caption(
        "HBase handles low-latency random reads/writes for mutable customer & product master profiles "
        "using reversed/salted row keys (`CUST` -> `100000#CUST`) to avoid RegionServer hotspotting."
    )
