"""Service health aggregation across all Big Data and NoSQL layers."""

from __future__ import annotations

from typing import Any, Dict, List

from backend.connectors.cassandra_connector import CassandraConnector
from backend.connectors.hbase_connector import HBaseConnector
from backend.connectors.hdfs_connector import HDFSConnector
from backend.connectors.hive_connector import HiveConnector


def check_all_services() -> List[Dict[str, Any]]:
    return [
        HDFSConnector().check_health(),
        HiveConnector().check_health(),
        HBaseConnector().check_health(),
        CassandraConnector().check_health(),
    ]
