"""Unified Analytics Service backed by real MapReduce outputs, Hive, HBase, Cassandra, and raw CSVs.

Every function returns real computed results from the active data layer (never hardcoded values).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from backend.config import settings
from backend.connectors.cassandra_connector import CassandraConnector
from backend.connectors.hbase_connector import HBaseConnector
from backend.connectors.hdfs_connector import HDFSConnector
from backend.connectors.hive_connector import HiveConnector
from backend.utils.logger import get_logger

logger = get_logger(__name__)


class AnalyticsService:
    def __init__(self):
        self.hdfs = HDFSConnector()
        self.hive = HiveConnector()
        self.hbase = HBaseConnector()
        self.cassandra = CassandraConnector()

    # ------------------------------------------------------------------
    # Raw Dataset Loaders (used for dynamic cross-filtering in Streamlit)
    # ------------------------------------------------------------------
    def load_raw_tables(self) -> Dict[str, pd.DataFrame]:
        raw = settings.raw_dir
        tables = {
            "customers": pd.read_csv(raw / "customers.csv"),
            "products": pd.read_csv(raw / "products.csv"),
            "orders": pd.read_csv(raw / "orders.csv", parse_dates=["order_date"]),
            "order_items": pd.read_csv(raw / "order_items.csv", parse_dates=["order_date"]),
            "payments": pd.read_csv(raw / "payments.csv", parse_dates=["payment_date"]),
            "reviews": pd.read_csv(raw / "reviews.csv", parse_dates=["review_date"]),
        }
        return tables

    # ------------------------------------------------------------------
    # Real Hadoop MapReduce Output Loaders (part-r-00000)
    # ------------------------------------------------------------------
    def _mr_part_file(self, job_name: str) -> Optional[Path]:
        candidate = settings.mapreduce_output_dir / job_name / "part-r-00000"
        return candidate if candidate.exists() else None

    def load_mapreduce_outputs(self) -> Dict[str, pd.DataFrame]:
        outputs: Dict[str, pd.DataFrame] = {}
        schemas = {
            "total_sales": ["metric", "order_count", "total_revenue", "avg_order_value"],
            "product_sales": ["product_id", "product_name", "category", "units_sold", "total_revenue", "order_line_count"],
            "city_revenue": ["city", "country", "total_orders", "completed_orders", "completed_revenue", "gross_revenue"],
            "monthly_sales": ["year_month", "total_orders", "completed_orders", "completed_revenue", "gross_revenue"],
            "top_selling_products": ["rank", "product_id", "product_name", "category", "units_sold", "total_revenue"],
            "customer_frequency": ["customer_id", "total_orders", "completed_orders", "total_spend", "completed_spend", "segment"],
            "payment_method": ["payment_method", "tx_count", "success_count", "failed_count", "refunded_count", "total_amount", "success_amount"],
        }
        for job_name, cols in schemas.items():
            part = self._mr_part_file(job_name)
            if part is None:
                continue
            try:
                df = pd.read_csv(part, sep="\t", header=None, names=cols)
                outputs[job_name] = df
            except Exception as exc:
                logger.warning("Failed parsing MapReduce output %s: %s", part, exc)
        return outputs

    def get_mapreduce_job_status(self) -> List[Dict[str, Any]]:
        jobs = [
            ("total_sales", "TotalSalesJob", "orders.csv"),
            ("product_sales", "ProductSalesJob", "order_items.csv"),
            ("city_revenue", "CityRevenueJob", "orders.csv"),
            ("monthly_sales", "MonthlySalesJob", "orders.csv"),
            ("top_selling_products", "TopSellingProductsJob", "order_items.csv"),
            ("customer_frequency", "CustomerFrequencyJob", "orders.csv"),
            ("payment_method", "PaymentMethodJob", "payments.csv"),
        ]
        rows = []
        for folder, cls_name, input_src in jobs:
            job_dir = settings.mapreduce_output_dir / folder
            success_flag = (job_dir / "_SUCCESS").exists()
            part_file = job_dir / "part-r-00000"
            row_count = 0
            size_kb = 0.0
            if part_file.exists():
                with part_file.open(encoding="utf-8") as f:
                    row_count = sum(1 for _ in f)
                size_kb = round(part_file.stat().st_size / 1024, 2)
            rows.append(
                {
                    "job_name": folder,
                    "java_class": cls_name,
                    "input_dataset": input_src,
                    "status": "SUCCEEDED" if success_flag else "NOT RUN",
                    "output_rows": row_count,
                    "output_size_kb": size_kb,
                }
            )
        return rows

    # ------------------------------------------------------------------
    # Filtering Helper
    # ------------------------------------------------------------------
    @staticmethod
    def filter_data(
        orders: pd.DataFrame,
        order_items: pd.DataFrame,
        payments: pd.DataFrame,
        start_date,
        end_date,
        categories: List[str],
        cities: List[str],
    ) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
        mask_o = (orders["order_date"] >= pd.Timestamp(start_date)) & (orders["order_date"] <= pd.Timestamp(end_date))
        if cities:
            mask_o &= orders["city"].isin(cities)
        filtered_orders = orders.loc[mask_o].copy()

        mask_i = (order_items["order_date"] >= pd.Timestamp(start_date)) & (order_items["order_date"] <= pd.Timestamp(end_date))
        mask_i &= order_items["order_id"].isin(filtered_orders["order_id"])
        if categories:
            mask_i &= order_items["category"].isin(categories)
            valid_oids = set(order_items.loc[mask_i, "order_id"])
            filtered_orders = filtered_orders.loc[filtered_orders["order_id"].isin(valid_oids)].copy()

        filtered_items = order_items.loc[mask_i].copy()
        filtered_payments = payments.loc[payments["order_id"].isin(filtered_orders["order_id"])].copy()
        return filtered_orders, filtered_items, filtered_payments

    # ------------------------------------------------------------------
    # Live Hive Analytical Query (with transparent MapReduce/Pandas fallback)
    # ------------------------------------------------------------------
    def get_hive_analytical_preview(self) -> Dict[str, Any]:
        health = self.hive.check_health()
        if health["status"] == "CONNECTED":
            df = self.hive.query_df(
                """
                SELECT order_status, COUNT(*) AS order_count, ROUND(SUM(total_amount), 2) AS total_value
                FROM orders
                GROUP BY order_status
                ORDER BY order_count DESC
                """
            )
            if df is not None and not df.empty:
                return {"source": "live_hive", "df": df, "health": health}

        # Fallback: compute exact same SQL query against local orders.csv
        orders = pd.read_csv(settings.raw_dir / "orders.csv")
        df = (
            orders.groupby("order_status", as_index=False)
            .agg(order_count=("order_id", "count"), total_value=("total_amount", "sum"))
            .sort_values("order_count", ascending=False)
        )
        df["total_value"] = df["total_value"].round(2)
        return {"source": "local_csv_equivalent", "df": df, "health": health}
