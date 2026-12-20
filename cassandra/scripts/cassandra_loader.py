#!/usr/bin/env python3
"""Load e-commerce order events, audit history, activity, and product purchases into LIVE Cassandra.

Uses batched/concurrent asynchronous execution with prepared statements for high write throughput.
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
import time
import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()


def _parse_date(date_str: str):
    return datetime.strptime(date_str, "%Y-%m-%d").date()


def _parse_ts(ts_str: str):
    return datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")


def load_cassandra(raw_dir: Path, max_orders: int = 10_000, max_items: int = 20_000) -> dict:
    from cassandra.cluster import Cluster
    from cassandra.concurrent import execute_concurrent_with_args

    hosts = [h.strip() for h in os.getenv("CASSANDRA_HOSTS", "127.0.0.1").split(",") if h.strip()]
    port = int(os.getenv("CASSANDRA_PORT", "9042"))
    keyspace = os.getenv("CASSANDRA_KEYSPACE", "ecommerce_keyspace")

    t0 = time.time()
    cluster = Cluster(contact_points=hosts, port=port, connect_timeout=10)
    session = cluster.connect()
    try:
        # Execute DDL scripts
        base = Path(__file__).resolve().parent
        for cql_file in ("01_create_keyspace.cql", "02_create_tables.cql"):
            cql_text = (base / cql_file).read_text(encoding="utf-8")
            for stmt in cql_text.split(";"):
                cleaned = "\n".join(
                    line for line in stmt.splitlines() if not line.strip().startswith("--")
                ).strip()
                if cleaned:
                    session.execute(cleaned)

        session.set_keyspace(keyspace)

        # Prepared statements for high-speed idempotent ingestion
        ins_order = session.prepare(
            """
            INSERT INTO customer_orders (
                customer_id, order_date, order_id, order_timestamp,
                city, country, order_status, total_amount, item_count,
                payment_method, payment_status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        ins_history = session.prepare(
            """
            INSERT INTO order_history (
                order_id, status_timestamp, order_status, payment_status, amount, notes
            ) VALUES (?, ?, ?, ?, ?, ?)
            """
        )
        ins_activity = session.prepare(
            """
            INSERT INTO customer_activity (
                customer_id, activity_month, activity_timestamp, event_id,
                event_type, reference_id, channel, metadata
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """
        )
        ins_prod_hist = session.prepare(
            """
            INSERT INTO product_purchase_history (
                product_id, purchase_date, order_id, order_item_id, category, product_name,
                quantity, unit_price, line_total
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
        )

        # Deterministic UUIDs per (order_id, stage) so reloads are idempotent without duplicates
        ns = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")

        order_rows = []
        history_rows = []
        activity_rows = []

        with (raw_dir / "orders.csv").open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for i, row in enumerate(reader):
                if max_orders and i >= max_orders:
                    break
                odate = _parse_date(row["order_date"])
                ots = _parse_ts(row["order_timestamp"])
                amount = Decimal(row["total_amount"])
                oid = row["order_id"]
                cid = row["customer_id"]
                status = row["order_status"]
                pstatus = row["payment_status"]
                month = row["order_date"][:7]

                order_rows.append((
                    cid, odate, oid, ots,
                    row["city"], row["country"], status,
                    amount, int(row["item_count"]),
                    row["payment_method"], pstatus,
                ))

                # Build realistic order lifecycle history entries
                history_rows.append((oid, ots, "Placed", "Pending", amount, "Order placed via checkout"))
                if status in ("Processing", "Shipped", "Completed", "Returned"):
                    history_rows.append((
                        oid, ots + timedelta(minutes=2), "PaymentConfirmed", pstatus,
                        amount, f"Payment processed via {row['payment_method']}",
                    ))
                if status in ("Shipped", "Completed", "Returned"):
                    history_rows.append((oid, ots + timedelta(hours=18), "Shipped", pstatus, amount, "Handed to carrier"))
                if status == "Completed":
                    history_rows.append((oid, ots + timedelta(days=3), "Completed", "Success", amount, "Delivered to customer"))
                elif status == "Cancelled":
                    history_rows.append((oid, ots + timedelta(hours=4), "Cancelled", pstatus, amount, "Order cancelled"))
                elif status == "Returned":
                    history_rows.append((oid, ots + timedelta(days=6), "Returned", "Refunded", amount, "Item returned and refunded"))

                # Customer activity event stream (deterministic UUID for idempotency)
                activity_rows.append((
                    cid, month, ots, uuid.uuid5(ns, f"{oid}:order_placed"),
                    "ORDER_PLACED", oid, "web", f"amount={amount},status={status}",
                ))

        print(f"[Cassandra] Loading {len(order_rows):,} customer_orders...")
        execute_concurrent_with_args(session, ins_order, order_rows, concurrency=50)

        print(f"[Cassandra] Loading {len(history_rows):,} order_history events...")
        execute_concurrent_with_args(session, ins_history, history_rows, concurrency=50)

        print(f"[Cassandra] Loading {len(activity_rows):,} customer_activity events...")
        execute_concurrent_with_args(session, ins_activity, activity_rows, concurrency=50)

        prod_hist_rows = []
        with (raw_dir / "order_items.csv").open(encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for i, row in enumerate(reader):
                if max_items and i >= max_items:
                    break
                prod_hist_rows.append((
                    row["product_id"],
                    _parse_date(row["order_date"]),
                    row["order_id"],
                    row["order_item_id"],
                    row["category"],
                    row["product_name"],
                    int(row["quantity"]),
                    Decimal(row["unit_price"]),
                    Decimal(row["line_total"]),
                ))

        print(f"[Cassandra] Loading {len(prod_hist_rows):,} product_purchase_history rows...")
        execute_concurrent_with_args(session, ins_prod_hist, prod_hist_rows, concurrency=50)

        elapsed = time.time() - t0
        summary = {
            "keyspace": keyspace,
            "customer_orders": len(order_rows),
            "order_history": len(history_rows),
            "customer_activity": len(activity_rows),
            "product_purchase_history": len(prod_hist_rows),
            "elapsed_sec": round(elapsed, 2),
        }
        print(f"[Cassandra] Load complete in {elapsed:.2f}s -> {summary}")
        return summary
    finally:
        cluster.shutdown()


def main() -> int:
    parser = argparse.ArgumentParser(description="Load e-commerce records into Apache Cassandra.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--max-orders", type=int, default=10_000, help="Orders to ingest (0 for all).")
    parser.add_argument("--max-items", type=int, default=20_000, help="Order items to ingest (0 for all).")
    args = parser.parse_args()
    try:
        load_cassandra(args.raw_dir, args.max_orders, args.max_items)
        return 0
    except Exception as exc:
        print(f"[Cassandra] Load failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
