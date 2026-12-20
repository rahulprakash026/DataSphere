"""Apache HBase connector using happybase (Thrift API) for low-latency profile & product CRUD."""

from __future__ import annotations

import socket
import time
from typing import Any, Dict, List, Optional

from backend.config import settings
from backend.utils.logger import get_logger

logger = get_logger(__name__)

CATEGORY_PREFIX = {
    "Electronics": "ELEC",
    "Fashion": "FASH",
    "Home & Kitchen": "HOME",
    "Books": "BOOK",
    "Beauty & Personal Care": "BEAU",
    "Sports & Outdoors": "SPRT",
    "Toys & Games": "TOYS",
}


def build_customer_row_key(customer_id: str) -> str:
    """Reverse numeric ID suffix to avoid RegionServer write hotspotting."""
    digits = "".join(ch for ch in customer_id if ch.isdigit())
    return f"{digits[::-1]}#CUST" if digits else customer_id


def build_product_row_key(product_id: str, category: str) -> str:
    """Category-prefixed key enabling fast prefix scans."""
    return f"{CATEGORY_PREFIX.get(category, 'OTHR')}#{product_id}"


def _decode_row(raw: Dict[bytes, bytes]) -> Dict[str, str]:
    return {k.decode("utf-8"): v.decode("utf-8") for k, v in raw.items()}


class HBaseConnector:
    def __init__(self, host: str | None = None, port: int | None = None):
        self.host = host or settings.hbase_host
        self.port = port or settings.hbase_port
        self.customers_table = settings.hbase_table_customers
        self.products_table = settings.hbase_table_products

    def _connect(self):
        import happybase

        return happybase.Connection(host=self.host, port=self.port, timeout=3000)

    def check_health(self) -> Dict[str, Any]:
        t0 = time.time()
        try:
            with socket.create_connection((self.host, self.port), timeout=1.5):
                pass
            conn = self._connect()
            try:
                tables = [t.decode("utf-8") if isinstance(t, bytes) else t for t in conn.tables()]
            finally:
                conn.close()
            latency_ms = round((time.time() - t0) * 1000, 1)
            return {
                "service": "Apache HBase (Thrift)",
                "endpoint": f"{self.host}:{self.port}",
                "status": "CONNECTED",
                "latency_ms": latency_ms,
                "details": f"Tables: {', '.join(tables) if tables else 'none'}",
            }
        except Exception as exc:
            return {
                "service": "Apache HBase (Thrift)",
                "endpoint": f"{self.host}:{self.port}",
                "status": "OFFLINE",
                "latency_ms": None,
                "details": f"HBase Thrift unreachable ({exc.__class__.__name__}). Start via Docker Compose.",
            }

    def put_customer(self, customer_id: str, data: Dict[str, str]) -> bool:
        rk = build_customer_row_key(customer_id).encode("utf-8")
        payload = {k.encode("utf-8"): str(v).encode("utf-8") for k, v in data.items()}
        conn = self._connect()
        try:
            conn.table(self.customers_table).put(rk, payload)
            return True
        finally:
            conn.close()

    def get_customer(self, customer_id: str) -> Optional[Dict[str, str]]:
        rk = build_customer_row_key(customer_id).encode("utf-8")
        conn = self._connect()
        try:
            raw = conn.table(self.customers_table).row(rk)
            return _decode_row(raw) if raw else None
        finally:
            conn.close()

    def delete_customer(self, customer_id: str) -> bool:
        rk = build_customer_row_key(customer_id).encode("utf-8")
        conn = self._connect()
        try:
            conn.table(self.customers_table).delete(rk)
            return True
        finally:
            conn.close()

    def scan_products(self, category: str | None = None, limit: int = 20) -> List[Dict[str, str]]:
        prefix = f"{CATEGORY_PREFIX[category]}#".encode("utf-8") if category in CATEGORY_PREFIX else None
        conn = self._connect()
        try:
            rows = []
            for rk, raw in conn.table(self.products_table).scan(row_prefix=prefix, limit=limit):
                item = _decode_row(raw)
                item["row_key"] = rk.decode("utf-8")
                rows.append(item)
            return rows
        finally:
            conn.close()
