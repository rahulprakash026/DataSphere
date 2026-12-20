# Project Report: E-Commerce Big Data Analytics Platform

## Abstract
This project implements an end-to-end E-Commerce Big Data Analytics Platform demonstrating how distributed storage (**Hadoop HDFS**), parallel batch computation (**Java MapReduce**), SQL-on-Hadoop warehousing (**Apache Hive**), column-oriented strongly consistent NoSQL lookups (**Apache HBase**), and high-availability query-driven NoSQL event storage (**Apache Cassandra**) work together behind an interactive **Streamlit** dashboard.

## 1. Problem Statement
Modern e-commerce platforms generate high-velocity, multi-entity transaction streams (orders, line items, payments, reviews) that quickly outgrow single-node relational databases for both batch historical aggregations and low-latency operational lookups.

## 2. Dataset Summary
Generated deterministically with Python (`NumPy` + `Faker`, seed `42`):

| File | Rows | Size (MB) | Primary Key |
|---|---:|---:|---|
| `customers.csv` | 10,000 | 1.21 | `customer_id` |
| `products.csv` | 1,000 | 0.10 | `product_id` |
| `orders.csv` | 50,000 | 5.24 | `order_id` |
| `order_items.csv` | 114,826 | 11.70 | `order_item_id` |
| `payments.csv` | 50,000 | 4.38 | `payment_id` |
| `reviews.csv` | 29,798 | 3.66 | `review_id` |
| **Total** | **255,624** | **26.29** | **0 nulls, 0 dupes, max order/item diff = 0.00** |

*Scales to 1M+ records with `python3 scripts/generate_dataset.py --orders 200000`.*

## 3. Verified MapReduce Results (Executed on Apache Hadoop 3.5.0)
All 7 Java MapReduce programs compiled with `--release 8` into `mapreduce-1.0.0.jar` (32 KB) and ran cleanly against the generated CSVs:
- **Gross Orders**: `50,000` orders | **`$65,568,966.45`** gross value | **`$1,311.38`** AOV
- **Completed Orders**: `35,016` orders | **`$45,879,173.91`** completed revenue | **`$1,310.23`** AOV
- **Top Product**: `PROD00003` (*Zenith Mechanical Keyboard Edition #3*, Electronics) — `3,559` units, **`$5,177,170.53`**
- **Monthly Buckets**: `47` months (`2023-01` through `2026-11`)
- **Cities Analyzed**: `24` cities across 6 countries
- **Active Ordering Customers**: `9,612` unique customers segmented into `VIP`, `Loyal`, `Repeat`, `One-Time`
- **Payment Methods**: `6` payment rails (Credit Card, UPI, Debit Card, Digital Wallet, Net Banking, Cash on Delivery)

## 4. Verified Live NoSQL Results (Apache Cassandra 5.0.8)
`ecommerce_keyspace` was created and loaded live on `127.0.0.1:9042` with `75,246` records in `8.68s`:
- `customer_orders`: `10,000` rows
- `order_history`: `35,246` lifecycle audit events
- `customer_activity`: `10,000` monthly-bucketed events
- `product_purchase_history`: `20,000` lossless line-item rows

## 5. Key Engineering Decisions
1. **Quote-aware CSV parsing (`CsvParser.java`)** in MapReduce mappers prevents silent column shifting from commas inside quoted strings.
2. **Reversed numeric row keys** in HBase (`CUST000123` → `321000#CUST`) prevent RegionServer write hotspotting.
3. **Time-bucketed partition keys** in Cassandra (`(customer_id, activity_month)`) avoid unbounded partition growth.
4. **Lossless clustering key** in Cassandra `product_purchase_history` includes `order_item_id` so two identical SKUs in one order never overwrite each other.
5. **Exact version compatibility** in Docker Compose: `apache/hive:4.0.0` natively bundles Hadoop `3.3.6`, matched with `apache/hadoop:3.3.6` HDFS/YARN containers, `postgres:15-alpine` metastore, `hbase:2.5.10` (Temurin JDK 11), and `cassandra:5.0`.
6. **Transparent provenance badges** on the Streamlit dashboard explicitly show whether a metric came from MapReduce output, live Cassandra, live Hive, live HBase, or local cross-filtered CSV.

## 6. Future Improvements
- Add Apache Kafka + Spark Structured Streaming for real-time order ingestion.
- Automate daily MapReduce/Hive batch DAGs with Apache Airflow.
- Add role-based authentication and TLS/Kerberos for production hardening.
- Deploy Kubernetes Helm charts for horizontally scaled DataNodes, RegionServers, and Cassandra nodes.
