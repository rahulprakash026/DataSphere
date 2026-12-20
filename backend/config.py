"""Centralized environment-based configuration for all services."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import List

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class Settings:
    app_env: str = os.getenv("APP_ENV", "local")
    log_level: str = os.getenv("LOG_LEVEL", "INFO")

    # Local paths
    data_dir: Path = PROJECT_ROOT / os.getenv("DATA_DIR", "data")
    raw_dir: Path = PROJECT_ROOT / os.getenv("DATA_DIR", "data") / "raw"
    mapreduce_output_dir: Path = PROJECT_ROOT / os.getenv("MAPREDUCE_OUTPUT_DIR", "data/processed/mapreduce")
    mapreduce_jar: Path = PROJECT_ROOT / os.getenv("MAPREDUCE_JAR", "mapreduce/target/ecommerce-mapreduce-1.0.0.jar")
    hive_queries_dir: Path = PROJECT_ROOT / "hive" / "queries"

    # Hadoop HDFS
    hdfs_host: str = os.getenv("HDFS_NAMENODE_HOST", "localhost")
    hdfs_port: int = int(os.getenv("HDFS_NAMENODE_PORT", "9000"))
    hdfs_webhdfs_port: int = int(os.getenv("HDFS_WEBHDFS_PORT", "9870"))
    hdfs_user: str = os.getenv("HDFS_USER", "hadoop")
    hdfs_base_path: str = os.getenv("HDFS_BASE_PATH", "/ecommerce")

    # Apache Hive
    hive_host: str = os.getenv("HIVE_HOST", "localhost")
    hive_port: int = int(os.getenv("HIVE_PORT", "10000"))
    hive_user: str = os.getenv("HIVE_USER", "hive")
    hive_password: str = os.getenv("HIVE_PASSWORD", "")
    hive_auth: str = os.getenv("HIVE_AUTH", "NOSASL")
    hive_database: str = os.getenv("HIVE_DATABASE", "ecommerce_db")

    # Apache HBase
    hbase_host: str = os.getenv("HBASE_HOST", "localhost")
    hbase_port: int = int(os.getenv("HBASE_PORT", "9090"))
    hbase_table_customers: str = os.getenv("HBASE_TABLE_CUSTOMERS", "ecommerce:customers")
    hbase_table_products: str = os.getenv("HBASE_TABLE_PRODUCTS", "ecommerce:products")

    # Apache Cassandra
    cassandra_hosts_raw: str = os.getenv("CASSANDRA_HOSTS", "127.0.0.1")
    cassandra_port: int = int(os.getenv("CASSANDRA_PORT", "9042"))
    cassandra_keyspace: str = os.getenv("CASSANDRA_KEYSPACE", "ecommerce_keyspace")
    cassandra_username: str = os.getenv("CASSANDRA_USERNAME", "")
    cassandra_password: str = os.getenv("CASSANDRA_PASSWORD", "")
    cassandra_connect_timeout: int = int(os.getenv("CASSANDRA_CONNECT_TIMEOUT", "5"))

    @property
    def cassandra_hosts(self) -> List[str]:
        return [h.strip() for h in self.cassandra_hosts_raw.split(",") if h.strip()]

    @property
    def webhdfs_url(self) -> str:
        return f"http://{self.hdfs_host}:{self.hdfs_webhdfs_port}"


settings = Settings()
