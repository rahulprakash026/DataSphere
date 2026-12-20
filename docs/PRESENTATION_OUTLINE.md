# Presentation Outline (12 Slides)

1. **Title Slide** — E-Commerce Big Data Analytics Platform (HDFS, MapReduce, Hive, HBase, Cassandra, Streamlit)
2. **Motivation & Problem Statement** — Why single-node RDBMS fails for mixed batch analytics + high-velocity order events
3. **Project Objectives** — Business KPIs, customer segmentation, multi-year trends, dual NoSQL separation
4. **System Architecture** — Walkthrough of `docs/SYSTEM_ARCHITECTURE.md` Mermaid diagram
5. **Dataset Generation & Integrity** — 255,624 synthetic records, Zipf skew, Q4 seasonality, 0 nulls/dupes, scales to 1M+
6. **Hadoop HDFS & Directory Design** — `/ecommerce/{raw,processed,analytics,reports}`, WebHDFS + CLI scripts
7. **7 Java MapReduce Jobs** — Mapper/Combiner/Reducer/Top-K TreeMap pattern & exact Hadoop 3.5.0 outputs
8. **Apache Hive Warehouse (`ecommerce_db`)** — External CSV → SNAPPY-compressed partitioned ORC + 10 analytical HiveQL queries
9. **HBase vs Cassandra (Crucial Design Slide)** — CP strongly consistent profiles (`321000#CUST`) vs AP high-write event streams (`(customer_id, activity_month)`)
10. **Live Demo: Cassandra + Streamlit Dashboard** — 6 interactive pages, global filters, live Cassandra lookup, data-source badges
11. **Docker Compose & Testing** — Resource profiles (`core`, `nosql`, `dashboard`, `full`), exact pytest parity checks against Pandas
12. **Key Learnings & Future Scope** — Real-world bug caught (`order_item_id` clustering key!), Kafka/Airflow/K8s next steps
