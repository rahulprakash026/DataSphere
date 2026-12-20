"""Apache Hive connector using PyHive (HiveServer2 Thrift protocol)."""

from __future__ import annotations

import socket
import time
from typing import Any, Dict, Optional

import pandas as pd

from backend.config import settings
from backend.utils.logger import get_logger

logger = get_logger(__name__)


class HiveConnector:
    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        username: str | None = None,
        password: str | None = None,
        auth: str | None = None,
        database: str | None = None,
    ):
        self.host = host or settings.hive_host
        self.port = port or settings.hive_port
        self.username = username or settings.hive_user
        self.password = password if password is not None else settings.hive_password
        self.auth = auth or settings.hive_auth
        self.database = database or settings.hive_database

    def _connect(self):
        from pyhive import hive

        kwargs: Dict[str, Any] = {
            "host": self.host,
            "port": self.port,
            "username": self.username,
            "database": self.database,
            "auth": self.auth,
        }
        if self.password:
            kwargs["password"] = self.password
        return hive.Connection(**kwargs)

    def check_health(self) -> Dict[str, Any]:
        t0 = time.time()
        try:
            with socket.create_connection((self.host, self.port), timeout=1.5):
                pass
            conn = self._connect()
            try:
                cur = conn.cursor()
                cur.execute("SHOW TABLES")
                tables = cur.fetchall()
            finally:
                conn.close()
            latency_ms = round((time.time() - t0) * 1000, 1)
            return {
                "service": "Apache Hive (HiveServer2)",
                "endpoint": f"{self.host}:{self.port}",
                "status": "CONNECTED",
                "latency_ms": latency_ms,
                "details": f"Database '{self.database}' ({len(tables)} tables)",
            }
        except Exception as exc:
            return {
                "service": "Apache Hive (HiveServer2)",
                "endpoint": f"{self.host}:{self.port}",
                "status": "OFFLINE",
                "latency_ms": None,
                "details": f"HiveServer2 unreachable ({exc.__class__.__name__}). Start via Docker Compose.",
            }

    def query_df(self, sql: str) -> Optional[pd.DataFrame]:
        conn = None
        try:
            conn = self._connect()
            return pd.read_sql(sql, conn)
        except Exception as exc:
            logger.warning("Hive query failed: %s", exc)
            return None
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
