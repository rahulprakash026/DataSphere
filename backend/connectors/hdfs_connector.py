"""Hadoop HDFS connector using WebHDFS (hdfs library) with TCP health check."""

from __future__ import annotations

import socket
import time
from typing import Any, Dict, List

from backend.config import settings
from backend.utils.logger import get_logger

logger = get_logger(__name__)


class HDFSConnector:
    def __init__(
        self,
        host: str | None = None,
        webhdfs_port: int | None = None,
        namenode_port: int | None = None,
        user: str | None = None,
        base_path: str | None = None,
    ):
        self.host = host or settings.hdfs_host
        self.webhdfs_port = webhdfs_port or settings.hdfs_webhdfs_port
        self.namenode_port = namenode_port or settings.hdfs_port
        self.user = user or settings.hdfs_user
        self.base_path = base_path or settings.hdfs_base_path

    def _get_client(self):
        from hdfs import InsecureClient

        return InsecureClient(f"http://{self.host}:{self.webhdfs_port}", user=self.user, timeout=5)

    def check_health(self) -> Dict[str, Any]:
        t0 = time.time()
        try:
            with socket.create_connection((self.host, self.webhdfs_port), timeout=1.5):
                pass
            client = self._get_client()
            client.status("/", strict=True)
            latency_ms = round((time.time() - t0) * 1000, 1)
            return {
                "service": "Hadoop HDFS (WebHDFS)",
                "endpoint": f"{self.host}:{self.webhdfs_port}",
                "status": "CONNECTED",
                "latency_ms": latency_ms,
                "details": f"Base path: {self.base_path}",
            }
        except Exception as exc:
            return {
                "service": "Hadoop HDFS (WebHDFS)",
                "endpoint": f"{self.host}:{self.webhdfs_port}",
                "status": "OFFLINE",
                "latency_ms": None,
                "details": f"WebHDFS unreachable ({exc.__class__.__name__}). Local Hadoop JAR mode available.",
            }

    def list_files(self, path: str | None = None) -> List[Dict[str, Any]]:
        target = path or self.base_path
        try:
            client = self._get_client()
            items = client.list(target, status=True)
            results = []
            for name, meta in items:
                results.append(
                    {
                        "name": name,
                        "path": f"{target.rstrip('/')}/{name}",
                        "type": meta.get("type", "UNKNOWN"),
                        "size_bytes": meta.get("length", 0),
                        "replication": meta.get("replication", 0),
                        "source": "live_hdfs",
                    }
                )
            return results
        except Exception as exc:
            logger.warning("HDFS list_files failed for %s: %s", target, exc)
            return []

    def list_files_recursive(self, path: str | None = None) -> List[Dict[str, Any]]:
        """Recursively list actual files stored in live WebHDFS."""
        target = path or self.base_path
        results: List[Dict[str, Any]] = []
        try:
            client = self._get_client()
            for root, _dirs, files in client.walk(target):
                for name in sorted(files):
                    if name.startswith("."):
                        continue
                    full_path = f"{root.rstrip('/')}/{name}"
                    meta = client.status(full_path, strict=False)
                    if not meta:
                        continue
                    results.append(
                        {
                            "path": full_path,
                            "size_kb": round(meta.get("length", 0) / 1024, 2),
                            "replication": meta.get("replication", 0),
                            "block_size_mb": round(meta.get("blockSize", 0) / (1024 * 1024), 1),
                            "source": "live_hdfs",
                        }
                    )
            return results
        except Exception as exc:
            logger.warning("HDFS recursive walk failed for %s: %s", target, exc)
            return []

    def list_local_staging(self) -> List[Dict[str, Any]]:
        """Inspect local raw & processed directories staged for/from HDFS."""
        records: List[Dict[str, Any]] = []
        for label, folder in [
            ("raw", settings.raw_dir),
            ("processed/mapreduce", settings.mapreduce_output_dir),
        ]:
            if not folder.exists():
                continue
            for p in sorted(folder.rglob("*")):
                if p.is_file() and not p.name.startswith(".") and p.name != "_SUCCESS":
                    rel = p.relative_to(folder)
                    records.append(
                        {
                            "layer": label,
                            "name": str(rel),
                            "hdfs_target": f"{self.base_path}/{label}/{rel}",
                            "size_kb": round(p.stat().st_size / 1024, 1),
                            "source": "local_staging",
                        }
                    )
        return records
