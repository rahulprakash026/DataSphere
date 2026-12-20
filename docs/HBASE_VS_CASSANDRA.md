# Why Both HBase and Cassandra? Clear Architectural Separation

A common mistake in Big Data projects is treating **Apache HBase** and **Apache Cassandra** as interchangeable NoSQL databases. In this platform, each database owns a fundamentally different workload aligned with its internal architecture and CAP trade-offs.

| Dimension | Apache HBase (`ecommerce` namespace) | Apache Cassandra (`ecommerce_keyspace`) |
|---|---|---|
| **CAP Theorem Profile** | **CP** (Strong Consistency + Partition Tolerance via single-master RegionServers + ZooKeeper) | **AP** (High Availability + Tunable Consistency via leaderless peer-to-peer ring) |
| **Underlying Storage** | Layered directly on **HDFS** | Own local SSTables & commit log per node |
| **Write Pattern** | Moderate updates, strongly consistent overwrites, **versioned cell history** | **Extreme write throughput**, append-heavy immutable event/time-series streams |
| **Read Pattern** | Random point lookups by row key, sparse column fetches, prefix scans | Partition-key scoped time-ordered range slices (newest first) |
| **Assigned Entities** | `ecommerce:customers` (mutable profiles & loyalty tier), `ecommerce:products` (price, stock, rating) | `customer_orders`, `order_history`, `customer_activity`, `product_purchase_history` |
| **Key Example** | `CUST000123` → `321000#CUST` (reversed digits prevent hotspotting) | `((customer_id, activity_month), activity_timestamp, event_id)` (time-bucketed partition) |
| **Failure Mode** | Single-region failover via ZooKeeper/HMaster recovery | Zero single point of failure; writes continue during node loss |

## Real-World Analogy
- **HBase** is your **strongly consistent master catalog & CRM ledger**: when a product's price or a customer's loyalty tier changes, you want every reader to immediately see the exact latest authoritative value (and keep up to 3–5 historical cell versions automatically).
- **Cassandra** is your **always-on global order & clickstream journal**: even during peak festive traffic across continents, writes must never block, and every query reads a sorted slice of recent orders, status transitions, or activity events for a known partition key.
