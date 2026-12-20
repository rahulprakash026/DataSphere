#!/usr/bin/env python3
"""Load customer profiles and product catalog into Apache HBase via Thrift (happybase).

Uses salted/reversed row keys for customers to prevent RegionServer write hotspotting,
and category-prefixed row keys for products to support fast category prefix scans.
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

CATEGORY_PREFIX = {
    "Electronics": "ELEC",
    "Fashion": "FASH",
    "Home & Kitchen": "HOME",
    "Books": "BOOK",
    "Beauty & Personal Care": "BEAU",
    "Sports & Outdoors": "SPRT",
    "Toys & Games": "TOYS",
}


def customer_row_key(customer_id: str) -> str:
    """Reverse numeric suffix to distribute sequential IDs evenly across HBase regions."""
    digits = "".join(ch for ch in customer_id if ch.isdigit())
    return f"{digits[::-1]}#CUST" if digits else customer_id


def product_row_key(product_id: str, category: str) -> str:
    """Prefix product_id with 4-char category code for efficient prefix scans."""
    prefix = CATEGORY_PREFIX.get(category, "OTHR")
    return f"{prefix}#{product_id}"


def ensure_tables(connection) -> None:
    existing = {t.decode("utf-8") if isinstance(t, bytes) else t for t in connection.tables()}
    cust_table = os.getenv("HBASE_TABLE_CUSTOMERS", "ecommerce:customers")
    prod_table = os.getenv("HBASE_TABLE_PRODUCTS", "ecommerce:products")

    if cust_table not in existing:
        connection.create_table(
            cust_table,
            {
                "profile": dict(max_versions=3),
                "contact": dict(max_versions=3),
                "stats": dict(max_versions=5),
            },
        )
        print(f"[HBase] Created table {cust_table}")

    if prod_table not in existing:
        connection.create_table(
            prod_table,
            {
                "info": dict(max_versions=3),
                "pricing": dict(max_versions=5),
                "metrics": dict(max_versions=5),
            },
        )
        print(f"[HBase] Created table {prod_table}")


def load_data(raw_dir: Path, limit_customers: int = 5000, limit_products: int = 1000) -> None:
    import happybase

    host = os.getenv("HBASE_HOST", "localhost")
    port = int(os.getenv("HBASE_PORT", "9090"))
    cust_table_name = os.getenv("HBASE_TABLE_CUSTOMERS", "ecommerce:customers")
    prod_table_name = os.getenv("HBASE_TABLE_PRODUCTS", "ecommerce:products")

    conn = happybase.Connection(host=host, port=port, timeout=10000)
    try:
        ensure_tables(conn)

        cust_table = conn.table(cust_table_name)
        loaded_cust = 0
        with (raw_dir / "customers.csv").open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            with cust_table.batch(batch_size=500) as batch:
                for row in reader:
                    rk = customer_row_key(row["customer_id"])
                    batch.put(
                        rk.encode("utf-8"),
                        {
                            b"profile:customer_id": row["customer_id"].encode(),
                            b"profile:full_name": row["full_name"].encode(),
                            b"profile:signup_date": row["signup_date"].encode(),
                            b"profile:loyalty_tier": row["loyalty_tier"].encode(),
                            b"contact:email": row["email"].encode(),
                            b"contact:phone": row["phone"].encode(),
                            b"contact:city": row["city"].encode(),
                            b"contact:state": row["state"].encode(),
                            b"contact:country": row["country"].encode(),
                        },
                    )
                    loaded_cust += 1
                    if limit_customers and loaded_cust >= limit_customers:
                        break
        print(f"[HBase] Loaded {loaded_cust:,} customers into {cust_table_name}")

        prod_table = conn.table(prod_table_name)
        loaded_prod = 0
        with (raw_dir / "products.csv").open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            with prod_table.batch(batch_size=500) as batch:
                for row in reader:
                    rk = product_row_key(row["product_id"], row["category"])
                    batch.put(
                        rk.encode("utf-8"),
                        {
                            b"info:product_id": row["product_id"].encode(),
                            b"info:product_name": row["product_name"].encode(),
                            b"info:category": row["category"].encode(),
                            b"info:sub_category": row["sub_category"].encode(),
                            b"info:brand": row["brand"].encode(),
                            b"pricing:unit_price": row["unit_price"].encode(),
                            b"pricing:cost_price": row["cost_price"].encode(),
                            b"metrics:stock_qty": row["stock_qty"].encode(),
                            b"metrics:rating_avg": row["rating_avg"].encode(),
                        },
                    )
                    loaded_prod += 1
                    if limit_products and loaded_prod >= limit_products:
                        break
        print(f"[HBase] Loaded {loaded_prod:,} products into {prod_table_name}")
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Load e-commerce profiles into Apache HBase.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--limit-customers", type=int, default=5000)
    parser.add_argument("--limit-products", type=int, default=1000)
    args = parser.parse_args()
    try:
        load_data(args.raw_dir, args.limit_customers, args.limit_products)
        return 0
    except Exception as exc:
        print(f"[HBase] Load failed: {exc}", file=sys.stderr)
        print("[HBase] Verify HBase Master, RegionServer, and Thrift server (port 9090) are running.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
