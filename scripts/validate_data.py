#!/usr/bin/env python3
"""Validate generated e-commerce CSV datasets for schema, nulls, duplicates, and referential integrity."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Dict, List

import pandas as pd

REQUIRED_SCHEMAS: Dict[str, List[str]] = {
    "customers.csv": [
        "customer_id", "first_name", "last_name", "full_name", "email",
        "phone", "city", "state", "country", "signup_date", "loyalty_tier",
    ],
    "products.csv": [
        "product_id", "product_name", "category", "sub_category", "brand",
        "unit_price", "cost_price", "stock_qty", "rating_avg", "created_date",
    ],
    "orders.csv": [
        "order_id", "customer_id", "order_date", "order_timestamp", "city", "country",
        "order_status", "total_amount", "item_count", "payment_method", "payment_status",
    ],
    "order_items.csv": [
        "order_item_id", "order_id", "product_id", "category", "product_name",
        "quantity", "unit_price", "line_total", "order_date",
    ],
    "payments.csv": [
        "payment_id", "order_id", "customer_id", "payment_date", "payment_method",
        "payment_status", "amount", "transaction_ref",
    ],
    "reviews.csv": [
        "review_id", "order_id", "product_id", "customer_id", "rating",
        "review_title", "review_comment", "review_date", "verified_purchase",
    ],
}

PRIMARY_KEYS: Dict[str, str] = {
    "customers.csv": "customer_id",
    "products.csv": "product_id",
    "orders.csv": "order_id",
    "order_items.csv": "order_item_id",
    "payments.csv": "payment_id",
    "reviews.csv": "review_id",
}


def validate_directory(raw_dir: Path) -> Dict[str, object]:
    errors: List[str] = []
    summary: Dict[str, object] = {}
    frames: Dict[str, pd.DataFrame] = {}

    for filename, expected_cols in REQUIRED_SCHEMAS.items():
        path = raw_dir / filename
        if not path.exists():
            errors.append(f"Missing required file: {path}")
            continue

        df = pd.read_csv(path)
        frames[filename] = df

        if list(df.columns) != expected_cols:
            errors.append(f"{filename}: schema mismatch. Got {list(df.columns)}, expected {expected_cols}")

        if df.empty:
            errors.append(f"{filename}: dataset is empty")

        null_counts = int(df.isna().sum().sum())
        if null_counts > 0:
            errors.append(f"{filename}: found {null_counts} null values")

        pk = PRIMARY_KEYS[filename]
        dup_count = int(df[pk].duplicated().sum()) if pk in df.columns else 0
        if dup_count > 0:
            errors.append(f"{filename}: found {dup_count} duplicate primary keys in {pk}")

        summary[filename] = {
            "rows": len(df),
            "cols": len(df.columns),
            "size_mb": round(path.stat().st_size / (1024 * 1024), 2),
            "nulls": null_counts,
            "duplicate_pks": dup_count,
        }

    # Referential integrity checks
    if len(frames) == len(REQUIRED_SCHEMAS):
        cust_ids = set(frames["customers.csv"]["customer_id"])
        prod_ids = set(frames["products.csv"]["product_id"])
        order_ids = set(frames["orders.csv"]["order_id"])

        bad_oc = int((~frames["orders.csv"]["customer_id"].isin(cust_ids)).sum())
        bad_io = int((~frames["order_items.csv"]["order_id"].isin(order_ids)).sum())
        bad_ip = int((~frames["order_items.csv"]["product_id"].isin(prod_ids)).sum())
        bad_po = int((~frames["payments.csv"]["order_id"].isin(order_ids)).sum())
        bad_ro = int((~frames["reviews.csv"]["order_id"].isin(order_ids)).sum())

        for label, cnt in [
            ("orders.customer_id -> customers", bad_oc),
            ("order_items.order_id -> orders", bad_io),
            ("order_items.product_id -> products", bad_ip),
            ("payments.order_id -> orders", bad_po),
            ("reviews.order_id -> orders", bad_ro),
        ]:
            if cnt > 0:
                errors.append(f"Referential integrity failed ({label}): {cnt} orphan rows")

        # Monetary consistency check: order total_amount vs sum(order_items.line_total)
        item_totals = frames["order_items.csv"].groupby("order_id")["line_total"].sum().round(2)
        order_totals = frames["orders.csv"].set_index("order_id")["total_amount"].round(2)
        max_diff = float((order_totals - item_totals).abs().max())
        if max_diff > 0.02:
            errors.append(f"Monetary mismatch: max diff between orders and order_items = {max_diff:.4f}")

        # Negative / invalid numeric bounds
        if (frames["products.csv"]["unit_price"] <= 0).any():
            errors.append("products.csv contains non-positive unit_price")
        if (frames["order_items.csv"]["quantity"] <= 0).any():
            errors.append("order_items.csv contains non-positive quantity")
        if not frames["reviews.csv"]["rating"].between(1, 5).all():
            errors.append("reviews.csv contains ratings outside [1, 5]")

        summary["referential_integrity"] = "PASSED" if not errors else "FAILED"
        summary["max_order_item_diff"] = round(max_diff, 4)

    total_rows = sum(v["rows"] for k, v in summary.items() if isinstance(v, dict) and "rows" in v)
    return {
        "valid": len(errors) == 0,
        "total_rows": total_rows,
        "files": summary,
        "errors": errors,
    }


def main():
    parser = argparse.ArgumentParser(description="Validate generated e-commerce CSV datasets.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    args = parser.parse_args()

    result = validate_directory(args.raw_dir)
    print("\n=== CSV Validation Report ===")
    for fname, info in result["files"].items():
        if isinstance(info, dict):
            print(f"  {fname:<18} rows={info['rows']:>9,}  cols={info['cols']:>2}  size={info['size_mb']:>6.2f} MB  nulls={info['nulls']}  dup_pk={info['duplicate_pks']}")
        else:
            print(f"  {fname:<18} {info}")
    print(f"Total rows: {result['total_rows']:,}")

    if result["valid"]:
        print("STATUS: ALL CHECKS PASSED")
        sys.exit(0)
    else:
        print("STATUS: FAILED")
        for err in result["errors"]:
            print(f"  - {err}")
        sys.exit(1)


if __name__ == "__main__":
    main()
