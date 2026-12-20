# System Architecture & Data Flow Diagrams

## 1. End-to-End Platform Architecture

```mermaid
flowchart TB
    GEN["Python Dataset Generator\n(Faker + NumPy — 255K+ rows, scales to 1M+)"]
    RAW["Raw CSV Layer\ncustomers, products, orders,\norder_items, payments, reviews"]

    subgraph HADOOP["Apache Hadoop Layer (3.3.6 Docker / 3.5.0 Local)"]
        HDFS["HDFS Distributed Storage\n/ecommerce/{raw,processed,analytics,reports}"]
        MR["7 Java MapReduce Jobs\nTotalSales, ProductSales, CityRevenue,\nMonthlySales, TopSelling, CustomerFreq, PaymentMethod"]
        YARN["YARN ResourceManager &\nNodeManager"]
    end

    subgraph SQL_LAYER["Batch SQL Analytics Layer"]
        HIVE["Apache Hive 4.0.0\necommerce_db (ORC Partitioned)\nPostgreSQL Metastore"]
    end

    subgraph NOSQL["Dual NoSQL Operational Layer (Distinct Roles)"]
        HBASE["Apache HBase 2.5.10\nLow-latency mutable master lookups\n(ecommerce:customers, ecommerce:products)"]
        CASS["Apache Cassandra 5.0\nHigh-throughput time-series & events\n(ecommerce_keyspace — 4 query-driven tables)"]
    end

    subgraph APP["Integration & Presentation Layer"]
        PY["Python Backend Connectors\n(hdfs, PyHive, happybase, cassandra-driver)"]
        ST["Streamlit Interactive Dashboard\n(6 Pages + Plotly Charts + Live Health)"]
    end

    GEN --> RAW
    RAW --> HDFS
    HDFS --> MR
    YARN -.schedules.-> MR
    MR --> HDFS
    HDFS --> HIVE
    RAW --> HBASE
    RAW --> CASS
    HDFS --> PY
    HIVE --> PY
    HBASE --> PY
    CASS --> PY
    PY --> ST
```

## 2. Data Flow Diagram (DFD — Level 1)

```mermaid
flowchart LR
    A["Synthetic Data\nGenerator"] -->|"6 CSV files\n(255,624 rows)"| B["CSV Validator\n(Schema, PK, FK, Sum)"]
    B -->|"Validated Raw Data"| C["HDFS /ecommerce/raw"]
    C -->|"Parallel Splits"| D["MapReduce Engine\n(Java JAR)"]
    D -->|"part-r-00000 TSVs"| E["HDFS /ecommerce/processed"]
    C -->|"OpenCSVSerde"| F["Hive External Tables\n-> Partitioned ORC"]
    F -->|"10 Analytical Queries"| G["BI & Trend Analytics"]
    B -->|"Salted Row Keys"| H["HBase Master Profiles\n(Point Read/Write)"]
    B -->|"Async Prepared Batches"| I["Cassandra Event Tables\n(Time-Ordered Feeds)"]
    E --> J["Streamlit Dashboard"]
    G --> J
    H --> J
    I --> J
```

## 3. Component Port Map

| Service | Host Port | Protocol / Purpose |
|---|---:|---|
| Hadoop NameNode UI / WebHDFS | `9870` | HTTP UI & REST WebHDFS |
| Hadoop NameNode IPC | `9000` | HDFS Client RPC |
| Hadoop DataNode UI | `9864` | HTTP |
| YARN ResourceManager UI | `8088` | HTTP Job Scheduler |
| YARN NodeManager UI | `8042` | HTTP |
| Hive Metastore | `9083` | Thrift |
| HiveServer2 (Beeline / PyHive) | `10000` | Thrift JDBC |
| HiveServer2 Web UI | `10002` | HTTP |
| HBase Master Web UI | `16010` | HTTP |
| HBase RegionServer UI | `16030` | HTTP |
| HBase Thrift Server (`happybase`) | `9090` | Thrift |
| Apache Cassandra CQL | `9042` | CQL Native Transport |
| Streamlit Dashboard | `8501` | HTTP Web App |
