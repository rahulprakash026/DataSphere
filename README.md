# E-Commerce Big Data Analytics Platform

An end-to-end, industry-style Big Data Analytics Platform built with **Apache Hadoop HDFS**, **Java MapReduce**, **Apache Hive**, **Apache HBase**, **Apache Cassandra**, **Python**, **Docker Compose**, and an interactive **Streamlit** dashboard.

## Objectives
Analyze large-scale e-commerce transaction data (255,624 generated records out of the box, scalable to 1M+) across:
- Total revenue, gross order value, AOV & YoY growth
- Daily, monthly, and yearly sales trends & category mix
- Top 10 / least-selling products & review ratings
- Customer purchase frequency, repeat customers & RFM segmentation
- City-wise and country-wise sales distribution
- Order lifecycle statuses & payment method outcomes

## Technology Stack

| Layer | Technology | Role |
|---|---|---|
| Distributed Storage | **Apache Hadoop HDFS** (`3.3.6` Docker / `3.5.0` Local) | Stores raw CSVs and processed analytics under `/ecommerce` |
| Distributed Processing | **Java MapReduce** (Hadoop 3 API, Java 8 target) | 7 batch analytics jobs (Mapper, Combiner, Reducer, Top-K) |
| SQL Data Warehouse | **Apache Hive** (`4.0.0`, PostgreSQL metastore) | `ecommerce_db` external CSV → partitioned ORC + 10 HiveQL queries |
| Column-Oriented NoSQL | **Apache HBase** (`2.5.10`, Thrift API) | **CP** strongly consistent mutable customer & product profiles |
| Distributed NoSQL | **Apache Cassandra** (`5.0`) | **AP** high-write-throughput order feeds, audit history & activity streams |
| Backend Integration | **Python** (`hdfs`, `PyHive`, `happybase`, `cassandra-driver`) | Env-configured connectors, health checks & analytics service |
| Visualization | **Streamlit** + **Plotly** + **Pandas** | 6-page interactive dashboard with global filters & provenance badges |
| Containerization | **Docker Compose** (profiled stacks) | Reproducible deployment for low-RAM and full clusters |

> See [docs/HBASE_VS_CASSANDRA.md](docs/HBASE_VS_CASSANDRA.md) for why HBase and Cassandra own distinct, non-interchangeable responsibilities.

## Architecture
Full Mermaid diagrams (Architecture, DFD, Port Map) are in [docs/SYSTEM_ARCHITECTURE.md](docs/SYSTEM_ARCHITECTURE.md) and [docs/ER_DIAGRAM.md](docs/ER_DIAGRAM.md).

## Project Structure

```text
ecommerce-big-data-platform/
├── data/
│   ├── raw/                  # Generated CSV datasets (255,624 rows)
│   └── processed/mapreduce/  # Verified outputs from all 7 Java MapReduce jobs
├── hadoop/
│   ├── config/               # core-site, hdfs-site, mapred-site, yarn-site
│   └── scripts/              # hdfs_commands.sh & upload_to_hdfs.py
├── mapreduce/
│   ├── pom.xml               # Maven build targeting Java 8 / Hadoop 3.3.6+
│   ├── build_and_run.sh      # Instant javac or Maven build + local/HDFS runner
│   ├── src/main/java/com/ecommerce/analytics/
│   └── target/               # Compiled ecommerce-mapreduce-1.0.0.jar
├── hive/
│   ├── queries/              # 01_create_database .. 04_analytical_queries.hql
│   └── scripts/run_hive.sh
├── hbase/scripts/            # create_tables.hbase, crud_operations.hbase, hbase_loader.py
├── cassandra/scripts/        # 01..03 .cql + async cassandra_loader.py
├── backend/
│   ├── config.py             # Env-var configuration (zero hardcoded secrets)
│   ├── connectors/           # hdfs, hive, hbase, cassandra connectors
│   └── services/             # health_service.py, analytics_service.py
├── dashboard/
│   ├── app.py                # Page 1: Overview
│   ├── components/ui.py      # Theme, KPI cards, sidebar filters
│   └── pages/                # Pages 2–6 (Sales, Product, Customer, Order, Big Data)
├── docker/
│   ├── docker-compose.yml    # Profiled stack (core | nosql | dashboard | full)
│   ├── hbase/Dockerfile
│   └── streamlit/Dockerfile
├── docs/                     # Report, architecture, ER, HBase vs Cassandra, notebook
├── scripts/                  # generate_dataset.py, validate_data.py
├── tests/test_platform.py    # End-to-end automated verification suite
├── requirements.txt
├── .env.example
└── .gitignore
```

## Quick Start (Local Development)

### 1. Configure Environment & Install Python Packages
```bash
cd ecommerce-big-data-platform
cp .env.example .env
pip install -r requirements.txt
```

### 2. Generate & Validate Synthetic Datasets
Default creates **255,624 rows** (~26 MB). Scale to **1M+ rows** with `--orders 200000`:
```bash
python3 scripts/generate_dataset.py
python3 scripts/validate_data.py
```

### 3. Compile & Execute All 7 Java MapReduce Jobs
```bash
# Instant build using installed Hadoop classpath (no extra downloads)
bash mapreduce/build_and_run.sh --build javac --exec local

# Or Maven build + HDFS execution when cluster is running:
bash mapreduce/build_and_run.sh --build maven --exec hdfs
```

Verified sample outputs (`data/processed/mapreduce/`):
- `total_sales`: `ALL_ORDERS: 50,000 | $65,568,966.45` • `COMPLETED_ORDERS: 35,016 | $45,879,173.91`
- `top_selling_products`: `#1 PROD00003 (Electronics) — 3,559 units | $5,177,170.53`
- `monthly_sales`: `47` months (`2023-01` → `2026-11`)
- `city_revenue`: `24` cities across 6 countries
- `payment_method`: `6` payment methods with success/failed/refunded counts

### 4. Hadoop HDFS Operations
```bash
bash hadoop/scripts/hdfs_commands.sh init-dirs
python3 hadoop/scripts/upload_to_hdfs.py --raw-dir data/raw
bash hadoop/scripts/hdfs_commands.sh ls /ecommerce
bash hadoop/scripts/hdfs_commands.sh view /ecommerce/raw/orders/orders.csv
bash hadoop/scripts/hdfs_commands.sh download /ecommerce/processed/mapreduce data/processed
bash hadoop/scripts/hdfs_commands.sh report
```

### 5. Apache Hive (`ecommerce_db`)
```bash
bash hive/scripts/run_hive.sh
```

### 6. Apache HBase (`ecommerce:customers`, `ecommerce:products`)
```bash
hbase shell hbase/scripts/create_tables.hbase
hbase shell hbase/scripts/crud_operations.hbase
python3 hbase/scripts/hbase_loader.py --raw-dir data/raw
```

### 7. Apache Cassandra (`ecommerce_keyspace`)
```bash
python3 cassandra/scripts/cassandra_loader.py --max-orders 10000 --max-items 20000
cqlsh -f cassandra/scripts/03_crud_examples.cql
```

### 8. Launch the Interactive Streamlit Dashboard
```bash
streamlit run dashboard/app.py
```
Open `http://localhost:8501`.

### 9. Run Automated Tests
```bash
pytest -v
```

## Docker Compose Deployment (Profiled)
Because running Hadoop + Hive + HBase + Cassandra + Streamlit simultaneously requires substantial RAM (~10–12 GB recommended), `docker/docker-compose.yml` provides **resource profiles**:
```bash
docker compose -f docker/docker-compose.yml --profile core up -d       # HDFS + YARN + Hive + Postgres
docker compose -f docker/docker-compose.yml --profile nosql up -d      # HBase + Cassandra
docker compose -f docker/docker-compose.yml --profile dashboard up -d  # Streamlit UI
docker compose -f docker/docker-compose.yml --profile full up -d       # Full stack
```

## Dashboard Screenshots
*Add screenshots after launching `streamlit run dashboard/app.py`:*
- `docs/screenshots/01_overview.png` — Executive Overview KPIs & trends
- `docs/screenshots/02_sales.png` — Daily/Monthly/Yearly Sales Analytics
- `docs/screenshots/03_products.png` — Top & Least-Selling Products
- `docs/screenshots/04_customers.png` — Segmentation & Repeat Rate
- `docs/screenshots/05_orders.png` — Order Status & Payment Outcomes
- `docs/screenshots/06_big_data.png` — Live Health, HDFS, MapReduce, Hive, HBase & Cassandra

## Troubleshooting
- **HDFS / Hive / HBase show `OFFLINE` locally**: Expected if those containers aren't started yet. The dashboard clearly flags the exact source badge and serves verified MapReduce outputs + live Cassandra queries.
- **Docker out of memory (8 GB Mac)**: Start one profile at a time (`--profile core` or `--profile nosql`). Note that on Apple Silicon, `apache/hadoop:3.3.6` and `apache/hive:4.0.0` may run under QEMU emulation; local Homebrew Hadoop + Cassandra run natively with far lower overhead.
- **Duplicate rows when reloading Cassandra**: `cassandra_loader.py` uses deterministic `uuid5` event IDs and full composite primary keys (`order_item_id` included), so reloads are idempotent.
- **MapReduce `Output directory already exists`**: Handled automatically by `mapreduce/build_and_run.sh`.

## Documentation Index
- [System Architecture & Data Flow](docs/SYSTEM_ARCHITECTURE.md)
- [ER Diagram, HBase & Cassandra Models](docs/ER_DIAGRAM.md)
- [HBase vs Cassandra Design Decisions](docs/HBASE_VS_CASSANDRA.md)
- [Technical Project Report](docs/PROJECT_REPORT.md)
- [Presentation Outline (12 Slides)](docs/PRESENTATION_OUTLINE.md)
- [Exploration Notebook](docs/EXPLORATION_NOTEBOOK.ipynb)
