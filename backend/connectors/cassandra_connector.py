"""Apache Cassandra connector using cassandra-driver for high-throughput order & activity tables."""

from __future__ import annotations

import socket
import time
import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, List, Optional

from backend.config import settings
from backend.utils.logger import get_logger

logger = get_logger(__name__)


class CassandraConnector:
    def __init__(
        self,
        hosts: Optional[List[str]] = None,
        port: Optional[int] = None,
        keyspace: Optional[str] = None,
    ):
        self.hosts = hosts or settings.cassandra_hosts
        self.port = port or settings.cassandra_port
        self.keyspace = keyspace or settings.cassandra_keyspace

    def _connect(self, use_keyspace: bool = True):
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import Cluster

        auth_provider = None
        if settings.cassandra_username and settings.cassandra_password:
            auth_provider = PlainTextAuthProvider(
                username=settings.cassandra_username,
                password=settings.cassandra_password,
            )
        cluster = Cluster(
            contact_points=self.hosts,
            port=self.port,
            auth_provider=auth_provider,
            connect_timeout=settings.cassandra_connect_timeout,
        )
        session = cluster.connect(self.keyspace if use_keyspace else None)
        return cluster, session

    def check_health(self) -> Dict[str, Any]:
        t0 = time.time()
        cluster = None
        try:
            with socket.create_connection((self.hosts[0], self.port), timeout=1.5):
                pass
            cluster, session = self._connect(use_keyspace=False)
            row = session.execute("SELECT release_version, cluster_name FROM system.local").one()
            ks_row = session.execute(
                "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = %s",
                (self.keyspace,),
            ).one()
            table_count = 0
            if ks_row:
                trows = list(
                    session.execute(
                        "SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s",
                        (self.keyspace,),
                    )
                )
                table_count = len(trows)
            latency_ms = round((time.time() - t0) * 1000, 1)
            return {
                "service": "Apache Cassandra",
                "endpoint": f"{self.hosts[0]}:{self.port}",
                "status": "CONNECTED",
                "latency_ms": latency_ms,
                "details": (
                    f"v{row.release_version} | cluster='{row.cluster_name}' | "
                    f"keyspace='{self.keyspace}' ({table_count} tables)"
                ),
            }
        except Exception as exc:
            return {
                "service": "Apache Cassandra",
                "endpoint": f"{self.hosts[0]}:{self.port}",
                "status": "OFFLINE",
                "latency_ms": None,
                "details": f"Cassandra unreachable ({exc.__class__.__name__})",
            }
        finally:
            if cluster is not None:
                cluster.shutdown()

    def get_table_counts(self) -> Dict[str, int]:
        tables = [
            "customer_orders",
            "order_history",
            "customer_activity",
            "product_purchase_history",
        ]
        counts: Dict[str, int] = {}
        cluster = None
        try:
            cluster, session = self._connect(use_keyspace=True)
            for t in tables:
                row = session.execute(f"SELECT count(*) AS cnt FROM {t}").one()
                counts[t] = int(row.cnt) if row else 0
            return counts
        except Exception as exc:
            logger.warning("Failed to fetch Cassandra table counts: %s", exc)
            return counts
        finally:
            if cluster is not None:
                cluster.shutdown()

    def get_customer_orders(self, customer_id: str, limit: int = 25) -> List[Dict[str, Any]]:
        cluster = None
        try:
            cluster, session = self._connect(use_keyspace=True)
            stmt = session.prepare(
                """
                SELECT order_id, order_date, city, country, order_status,
                       total_amount, item_count, payment_method, payment_status
                FROM customer_orders
                WHERE customer_id = ?
                LIMIT ?
                """
            )
            rows = session.execute(stmt, (customer_id, limit))
            return [
                {
                    "order_id": r.order_id,
                    "order_date": str(r.order_date),
                    "city": r.city,
                    "country": r.country,
                    "order_status": r.order_status,
                    "total_amount": float(r.total_amount),
                    "item_count": r.item_count,
                    "payment_method": r.payment_method,
                    "payment_status": r.payment_status,
                }
                for r in rows
            ]
        except Exception as exc:
            logger.warning("Cassandra get_customer_orders failed: %s", exc)
            return []
        finally:
            if cluster is not None:
                cluster.shutdown()

    def get_order_history(self, order_id: str) -> List[Dict[str, Any]]:
        cluster = None
        try:
            cluster, session = self._connect(use_keyspace=True)
            stmt = session.prepare(
                """
                SELECT status_timestamp, order_status, payment_status, amount, notes
                FROM order_history
                WHERE order_id = ?
                """
            )
            rows = session.execute(stmt, (order_id,))
            return [
                {
                    "status_timestamp": str(r.status_timestamp),
                    "order_status": r.order_status,
                    "payment_status": r.payment_status,
                    "amount": float(r.amount),
                    "notes": r.notes,
                }
                for r in rows
            ]
        except Exception as exc:
            logger.warning("Cassandra get_order_history failed: %s", exc)
            return []
        finally:
            if cluster is not None:
                cluster.shutdown()

    def get_product_purchases(self, product_id: str, limit: int = 25) -> List[Dict[str, Any]]:
        cluster = None
        try:
            cluster, session = self._connect(use_keyspace=True)
            stmt = session.prepare(
                """
                SELECT purchase_date, order_id, category, product_name,
                       quantity, unit_price, line_total
                FROM product_purchase_history
                WHERE product_id = ?
                LIMIT ?
                """
            )
            rows = session.execute(stmt, (product_id, limit))
            return [
                {
                    "purchase_date": str(r.purchase_date),
                    "order_id": r.order_id,
                    "category": r.category,
                    "product_name": r.product_name,
                    "quantity": r.quantity,
                    "unit_price": float(r.unit_price),
                    "line_total": float(r.line_total),
                }
                for r in rows
            ]
        except Exception as exc:
            logger.warning("Cassandra get_product_purchases failed: %s", exc)
            return []
        finally:
            if cluster is not None:
                cluster.shutdown()

    def upsert_customer_order(self, order: Dict[str, Any]) -> bool:
        cluster = None
        try:
            cluster, session = self._connect(use_keyspace=True)
            stmt = session.prepare(
                """
                INSERT INTO customer_orders (
                    customer_id, order_date, order_id, order_timestamp,
                    city, country, order_status, total_amount, item_count,
                    payment_method, payment_status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """
            )
            odate = order["order_date"] if isinstance(order["order_date"], date) else datetime.strptime(order["order_date"], "%Y-%m-%d").date()
            ots = order["order_timestamp"] if isinstance(order["order_timestamp"], datetime) else datetime.strptime(order["order_timestamp"], "%Y-%m-%d %H:%M:%S")
            session.execute(
                stmt,
                (
                    order["customer_id"],
                    odate,
                    order["order_id"],
                    ots,
                    order["city"],
                    order["country"],
                    order["order_status"],
                    Decimal(str(order["total_amount"])),
                    int(order["item_count"]),
                    order["payment_method"],
                    order["payment_status"],
                ),
            )
            return True
        finally:
            if cluster is not None:
                cluster.shutdown()

    def delete_customer_order(self, customer_id: str, order_date: str, order_id: str) -> bool:
        cluster = None
        try:
            cluster, session = self._connect(use_keyspace=True)
            odate = datetime.strptime(order_date, "%Y-%m-%d").date() if isinstance(order_date, str) else order_date
            stmt = session.prepare(
                "DELETE FROM customer_orders WHERE customer_id = ? AND order_date = ? AND order_id = ?"
            )
            session.execute(stmt, (customer_id, odate, order_id))
            return True
        finally:
            if cluster is not None:
                cluster.shutdown()

    def log_customer_activity(
        self,
        customer_id: str,
        event_type: str,
        reference_id: str,
        channel: str = "web",
        metadata: str = "",
        ts: Optional[datetime] = None,
    ) -> uuid.UUID:
        event_ts = ts or datetime.utcnow()
        month = event_ts.strftime("%Y-%m")
        event_id = uuid.uuid4()
        cluster = None
        try:
            cluster, session = self._connect(use_keyspace=True)
            stmt = session.prepare(
                """
                INSERT INTO customer_activity (
                    customer_id, activity_month, activity_timestamp, event_id,
                    event_type, reference_id, channel, metadata
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """
            )
            session.execute(
                stmt,
                (customer_id, month, event_ts, event_id, event_type, reference_id, channel, metadata),
            )
            return event_id
        finally:
            if cluster is not None:
                cluster.shutdown()
