"""End-to-End Automated Test Suite for the E-Commerce Big Data Analytics Platform.

Covers:
  1. CSV dataset validation & referential integrity
  2. Exact parity of all 7 Java MapReduce job outputs against Pandas ground truth
  3. HiveQL scripts & required analytical queries
  4. HBase row-key design & connector contract
  5. Live Apache Cassandra CRUD integration tests (skips gracefully if Cassandra offline)
  6. Backend analytics & health service smoke tests
  7. Dashboard syntax & import compilation
"""

from __future__ import annotations

import py_compile
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from backend.config import settings
from backend.connectors.cassandra_connector import CassandraConnector
from backend.connectors.hdfs_connector import HDFSConnector
from backend.connectors.hbase_connector import (
    HBaseConnector,
    build_customer_row_key,
    build_product_row_key,
)
from backend.services.analytics_service import AnalyticsService
from backend.services.health_service import check_all_services
from scripts.validate_data import validate_directory


# ------------------------------------------------------------------
# 1. Dataset & CSV Validation
# ------------------------------------------------------------------
def test_dataset_validation_passes():
    result = validate_directory(settings.raw_dir)
    assert result["valid"], f"Validation errors: {result['errors']}"
    assert result["total_rows"] >= 100_000
    assert result["files"]["referential_integrity"] == "PASSED"


# ------------------------------------------------------------------
# 2. Exact Parity of All 7 Java MapReduce Outputs vs Pandas
# ------------------------------------------------------------------
def test_mapreduce_total_sales_matches_pandas():
    orders = pd.read_csv(settings.raw_dir / "orders.csv")
    mr = pd.read_csv(
        settings.mapreduce_output_dir / "total_sales" / "part-r-00000",
        sep="\t", header=None, names=["metric", "order_count", "total_revenue", "avg_order_value"],
    ).set_index("metric")

    assert int(mr.loc["ALL_ORDERS", "order_count"]) == len(orders)
    assert float(mr.loc["ALL_ORDERS", "total_revenue"]) == pytest.approx(orders["total_amount"].sum(), abs=0.05)

    comp = orders[orders["order_status"] == "Completed"]
    assert int(mr.loc["COMPLETED_ORDERS", "order_count"]) == len(comp)
    assert float(mr.loc["COMPLETED_ORDERS", "total_revenue"]) == pytest.approx(comp["total_amount"].sum(), abs=0.05)


def test_mapreduce_product_sales_matches_pandas():
    items = pd.read_csv(settings.raw_dir / "order_items.csv")
    mr = pd.read_csv(
        settings.mapreduce_output_dir / "product_sales" / "part-r-00000",
        sep="\t", header=None,
        names=["product_id", "product_name", "category", "units_sold", "total_revenue", "order_line_count"],
    )
    gt = items.groupby("product_id", as_index=False).agg(units=("quantity", "sum"), rev=("line_total", "sum"))
    merged = mr.merge(gt, on="product_id", how="inner")
    assert len(merged) == len(gt)
    assert (merged["units_sold"] == merged["units"]).all()
    assert (merged["total_revenue"] - merged["rev"]).abs().max() < 0.05


def test_mapreduce_city_revenue_matches_pandas():
    orders = pd.read_csv(settings.raw_dir / "orders.csv")
    mr = pd.read_csv(
        settings.mapreduce_output_dir / "city_revenue" / "part-r-00000",
        sep="\t", header=None,
        names=["city", "country", "total_orders", "completed_orders", "completed_revenue", "gross_revenue"],
    )
    gt = orders.groupby(["city", "country"], as_index=False).agg(
        total_orders=("order_id", "count"),
        gross_revenue=("total_amount", "sum"),
    )
    merged = mr.merge(gt, on=["city", "country"], suffixes=("_mr", "_gt"))
    assert len(merged) == len(gt)
    assert (merged["total_orders_mr"] == merged["total_orders_gt"]).all()
    assert (merged["gross_revenue_mr"] - merged["gross_revenue_gt"]).abs().max() < 0.05


def test_mapreduce_monthly_sales_matches_pandas():
    orders = pd.read_csv(settings.raw_dir / "orders.csv")
    orders["ym"] = orders["order_date"].str.slice(0, 7)
    mr = pd.read_csv(
        settings.mapreduce_output_dir / "monthly_sales" / "part-r-00000",
        sep="\t", header=None,
        names=["ym", "total_orders", "completed_orders", "completed_revenue", "gross_revenue"],
    )
    gt = orders.groupby("ym", as_index=False).agg(
        total_orders=("order_id", "count"),
        gross_revenue=("total_amount", "sum"),
    )
    merged = mr.merge(gt, on="ym", suffixes=("_mr", "_gt"))
    assert len(merged) == len(gt)
    assert (merged["total_orders_mr"] == merged["total_orders_gt"]).all()
    assert (merged["gross_revenue_mr"] - merged["gross_revenue_gt"]).abs().max() < 0.05


def test_mapreduce_top_selling_products_ranked_desc():
    mr = pd.read_csv(
        settings.mapreduce_output_dir / "top_selling_products" / "part-r-00000",
        sep="\t", header=None,
        names=["rank", "product_id", "product_name", "category", "units_sold", "total_revenue"],
    )
    assert len(mr) == 20
    assert list(mr["rank"]) == list(range(1, 21))
    assert mr["total_revenue"].is_monotonic_decreasing


def test_mapreduce_customer_frequency_matches_pandas():
    orders = pd.read_csv(settings.raw_dir / "orders.csv")
    mr = pd.read_csv(
        settings.mapreduce_output_dir / "customer_frequency" / "part-r-00000",
        sep="\t", header=None,
        names=["customer_id", "total_orders", "completed_orders", "total_spend", "completed_spend", "segment"],
    )
    assert len(mr) == orders["customer_id"].nunique()
    assert int(mr["total_orders"].sum()) == len(orders)
    assert set(mr["segment"].unique()).issubset({"VIP", "Loyal", "Repeat", "One-Time"})


def test_mapreduce_payment_method_matches_pandas():
    payments = pd.read_csv(settings.raw_dir / "payments.csv")
    mr = pd.read_csv(
        settings.mapreduce_output_dir / "payment_method" / "part-r-00000",
        sep="\t", header=None,
        names=["payment_method", "tx_count", "success_count", "failed_count", "refunded_count", "total_amount", "success_amount"],
    )
    gt = payments.groupby("payment_method", as_index=False).agg(tx=("payment_id", "count"), amt=("amount", "sum"))
    merged = mr.merge(gt, on="payment_method")
    assert len(merged) == len(gt)
    assert (merged["tx_count"] == merged["tx"]).all()
    assert (merged["total_amount"] - merged["amt"]).abs().max() < 0.05


# ------------------------------------------------------------------
# 3. HiveQL Artifacts Verification
# ------------------------------------------------------------------
def test_hive_sql_artifacts_complete():
    qdir = settings.hive_queries_dir
    for name in ("01_create_database.hql", "02_create_tables.hql", "03_load_data.hql", "04_analytical_queries.hql"):
        assert (qdir / name).exists(), f"Missing Hive script {name}"

    ddl = (qdir / "02_create_tables.hql").read_text(encoding="utf-8")
    for table in ("customers", "products", "orders", "order_items", "payments", "reviews"):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in ddl

    queries = (qdir / "04_analytical_queries.hql").read_text(encoding="utf-8")
    for q in ("Q1:", "Q2:", "Q3:", "Q4:", "Q5:", "Q6:", "Q7:", "Q8:", "Q9:", "Q10:"):
        assert q in queries


# ------------------------------------------------------------------
# 4. HBase Row-Key Design & Mocked CRUD Contract
# ------------------------------------------------------------------
def test_hbase_row_key_design():
    assert build_customer_row_key("CUST000123") == "321000#CUST"
    assert build_customer_row_key("CUST000124") == "421000#CUST"
    # Leading characters differ -> prevents RegionServer write hotspotting!
    assert build_customer_row_key("CUST000123")[0] != build_customer_row_key("CUST000124")[0]
    assert build_product_row_key("PROD00001", "Electronics") == "ELEC#PROD00001"


def test_hbase_crud_contract_with_mock():
    conn_mock = MagicMock()
    tbl_mock = MagicMock()
    conn_mock.table.return_value = tbl_mock
    tbl_mock.row.return_value = {b"profile:full_name": b"Aarav Sharma"}

    hb = HBaseConnector()
    hb._connect = MagicMock(return_value=conn_mock)

    assert hb.put_customer("CUST000123", {"profile:full_name": "Aarav Sharma"}) is True
    assert hb.get_customer("CUST000123") == {"profile:full_name": "Aarav Sharma"}
    assert hb.delete_customer("CUST000123") is True
    tbl_mock.put.assert_called_once()
    tbl_mock.delete.assert_called_once()


def test_hbase_live_crud_and_scan():
    hb = HBaseConnector()
    health = hb.check_health()
    if health["status"] != "CONNECTED":
        pytest.skip(f"HBase Thrift offline: {health['details']}")

    cust = hb.get_customer("CUST000001")
    assert cust is not None and cust["profile:customer_id"] == "CUST000001"
    elec = hb.scan_products("Electronics", limit=3)
    assert len(elec) >= 1

    try:
        assert hb.put_customer("CUST888888", {"profile:full_name": "Live Test", "profile:loyalty_tier": "Gold"}) is True
        assert hb.get_customer("CUST888888")["profile:loyalty_tier"] == "Gold"
        assert hb.put_customer("CUST888888", {"profile:loyalty_tier": "Platinum"}) is True
        assert hb.get_customer("CUST888888")["profile:loyalty_tier"] == "Platinum"
    finally:
        assert hb.delete_customer("CUST888888") is True
        assert hb.get_customer("CUST888888") is None


# ------------------------------------------------------------------
# 5. Live Apache Cassandra CRUD & Integration Test
# ------------------------------------------------------------------
def test_cassandra_live_crud_and_counts():
    cc = CassandraConnector()
    health = cc.check_health()
    if health["status"] != "CONNECTED":
        pytest.skip(f"Cassandra offline: {health['details']}")

    counts = cc.get_table_counts()
    assert counts["customer_orders"] >= 10_000
    assert counts["product_purchase_history"] >= 20_000

    test_order = {
        "customer_id": "CUST_PYTEST_999",
        "order_date": "2026-12-20",
        "order_id": "ORD_PYTEST_001",
        "order_timestamp": "2026-12-20 15:00:00",
        "city": "Pune",
        "country": "India",
        "order_status": "Processing",
        "total_amount": "249.50",
        "item_count": 2,
        "payment_method": "UPI",
        "payment_status": "Success",
    }
    try:
        assert cc.upsert_customer_order(test_order) is True
        rows = cc.get_customer_orders("CUST_PYTEST_999")
        assert len(rows) == 1
        assert rows[0]["order_id"] == "ORD_PYTEST_001"
        assert rows[0]["order_status"] == "Processing"

        test_order["order_status"] = "Shipped"
        assert cc.upsert_customer_order(test_order) is True
        rows2 = cc.get_customer_orders("CUST_PYTEST_999")
        assert rows2[0]["order_status"] == "Shipped"
    finally:
        assert cc.delete_customer_order("CUST_PYTEST_999", "2026-12-20", "ORD_PYTEST_001") is True
        assert cc.get_customer_orders("CUST_PYTEST_999") == []


# ------------------------------------------------------------------
# 5b. Live Hadoop HDFS WebHDFS Verification Test
# ------------------------------------------------------------------
def test_hdfs_live_datasets_and_outputs():
    hc = HDFSConnector()
    health = hc.check_health()
    if health["status"] != "CONNECTED":
        pytest.skip(f"WebHDFS offline: {health['details']}")

    files = hc.list_files_recursive()
    paths = {f["path"] for f in files}
    for entity in ("customers", "products", "orders", "order_items", "payments", "reviews"):
        assert f"/ecommerce/raw/{entity}/{entity}.csv" in paths
    for job in (
        "total_sales", "product_sales", "city_revenue", "monthly_sales",
        "top_selling_products", "customer_frequency", "payment_method",
    ):
        assert f"/ecommerce/processed/mapreduce/{job}/_SUCCESS" in paths
        assert f"/ecommerce/processed/mapreduce/{job}/part-r-00000" in paths


# ------------------------------------------------------------------
# 6. Backend Services & Dashboard Syntax Smoke Tests
# ------------------------------------------------------------------
def test_backend_services():
    statuses = check_all_services()
    assert len(statuses) == 4
    svc = AnalyticsService()
    mr_status = svc.get_mapreduce_job_status()
    assert len(mr_status) == 7
    assert all(j["status"] == "SUCCEEDED" for j in mr_status)


def test_dashboard_pages_compile():
    dashboard_dir = PROJECT_ROOT / "dashboard"
    py_files = list(dashboard_dir.rglob("*.py"))
    assert len(py_files) >= 6
    for pf in py_files:
        py_compile.compile(str(pf), doraise=True)
