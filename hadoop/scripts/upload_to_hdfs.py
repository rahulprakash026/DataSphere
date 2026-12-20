#!/usr/bin/env python3
"""Upload generated CSV datasets to Hadoop HDFS via WebHDFS (or CLI fallback).

Creates the structured HDFS directory tree:
  /ecommerce/raw/{customers,products,orders,order_items,payments,reviews}/
  /ecommerce/processed/mapreduce/
  /ecommerce/analytics/
  /ecommerce/reports/

Usage:
  python3 hadoop/scripts/upload_to_hdfs.py --raw-dir data/raw
  python3 hadoop/scripts/upload_to_hdfs.py --raw-dir data/raw --mode cli
"""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger("hdfs_uploader")

ENTITIES = ["customers", "products", "orders", "order_items", "payments", "reviews"]
SUBDIRS = [
    "raw/customers",
    "raw/products",
    "raw/orders",
    "raw/order_items",
    "raw/payments",
    "raw/reviews",
    "processed/mapreduce",
    "analytics",
    "reports",
]


def upload_via_webhdfs(raw_dir: Path, base_path: str) -> None:
    from hdfs import InsecureClient

    host = os.getenv("HDFS_NAMENODE_HOST", "localhost")
    port = os.getenv("HDFS_WEBHDFS_PORT", "9870")
    user = os.getenv("HDFS_USER", "hadoop")
    url = f"http://{host}:{port}"

    logger.info("Connecting to WebHDFS at %s as user '%s'", url, user)
    client = InsecureClient(url, user=user, timeout=15)

    for sub in SUBDIRS:
        remote_dir = f"{base_path}/{sub}"
        client.makedirs(remote_dir)
        logger.info("Ensured HDFS directory: %s", remote_dir)

    for entity in ENTITIES:
        local_file = raw_dir / f"{entity}.csv"
        if not local_file.exists():
            raise FileNotFoundError(f"Required dataset missing: {local_file}")
        remote_file = f"{base_path}/raw/{entity}/{entity}.csv"
        logger.info("Uploading %s -> %s", local_file.name, remote_file)
        client.upload(remote_file, str(local_file), overwrite=True)

    logger.info("WebHDFS upload completed successfully.")


def upload_via_cli(raw_dir: Path, base_path: str) -> None:
    for sub in SUBDIRS:
        remote_dir = f"{base_path}/{sub}"
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", remote_dir], check=True)
        logger.info("Ensured HDFS directory (CLI): %s", remote_dir)

    for entity in ENTITIES:
        local_file = raw_dir / f"{entity}.csv"
        if not local_file.exists():
            raise FileNotFoundError(f"Required dataset missing: {local_file}")
        remote_file = f"{base_path}/raw/{entity}/{entity}.csv"
        logger.info("Uploading %s -> %s (CLI)", local_file.name, remote_file)
        subprocess.run(["hdfs", "dfs", "-put", "-f", str(local_file), remote_file], check=True)

    logger.info("HDFS CLI upload completed successfully.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Upload raw e-commerce CSV files to Hadoop HDFS.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--base-path", type=str, default=os.getenv("HDFS_BASE_PATH", "/ecommerce"))
    parser.add_argument("--mode", choices=["auto", "webhdfs", "cli"], default="auto")
    args = parser.parse_args()

    try:
        if args.mode == "webhdfs":
            upload_via_webhdfs(args.raw_dir, args.base_path)
        elif args.mode == "cli":
            upload_via_cli(args.raw_dir, args.base_path)
        else:
            try:
                upload_via_webhdfs(args.raw_dir, args.base_path)
            except Exception as web_exc:
                logger.warning("WebHDFS unavailable (%s). Falling back to hdfs CLI...", web_exc)
                upload_via_cli(args.raw_dir, args.base_path)
        return 0
    except Exception as exc:
        logger.error("HDFS upload failed: %s", exc)
        logger.error(
            "Ensure Hadoop NameNode/DataNode is running (Docker or pseudo-distributed mode), "
            "or run MapReduce jobs in local filesystem mode for development."
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
