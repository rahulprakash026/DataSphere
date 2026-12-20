-- ==============================================================================
-- Apache Cassandra Query-Driven Table Modeling
-- Keyspace: ecommerce_keyspace
-- ==============================================================================
USE ecommerce_keyspace;

-- 1. Customer Orders (Query: "Fetch recent orders for a given customer_id")
--    Partition Key  : customer_id
--    Clustering Keys: order_date DESC, order_id DESC
CREATE TABLE IF NOT EXISTS customer_orders (
    customer_id      text,
    order_date       date,
    order_id         text,
    order_timestamp  timestamp,
    city             text,
    country          text,
    order_status     text,
    total_amount     decimal,
    item_count       int,
    payment_method   text,
    payment_status   text,
    PRIMARY KEY ((customer_id), order_date, order_id)
) WITH CLUSTERING ORDER BY (order_date DESC, order_id DESC)
  AND comment = 'Customer-centric order lookup sorted newest first';

-- 2. Order History / State Audit Trail (Query: "Track status transitions for an order_id")
--    Partition Key  : order_id
--    Clustering Key : status_timestamp DESC
CREATE TABLE IF NOT EXISTS order_history (
    order_id          text,
    status_timestamp  timestamp,
    order_status      text,
    payment_status    text,
    amount            decimal,
    notes             text,
    PRIMARY KEY ((order_id), status_timestamp)
) WITH CLUSTERING ORDER BY (status_timestamp DESC)
  AND comment = 'Append-only order lifecycle and payment status audit trail';

-- 3. Customer Activity Stream (Query: "Fetch customer activity events for a given month")
--    Composite Partition Key: (customer_id, activity_month) prevents unbounded partitions!
--    Clustering Keys        : activity_timestamp DESC, event_id DESC
CREATE TABLE IF NOT EXISTS customer_activity (
    customer_id         text,
    activity_month      text,
    activity_timestamp  timestamp,
    event_id            uuid,
    event_type          text,
    reference_id        text,
    channel             text,
    metadata            text,
    PRIMARY KEY ((customer_id, activity_month), activity_timestamp, event_id)
) WITH CLUSTERING ORDER BY (activity_timestamp DESC, event_id DESC)
  AND comment = 'Time-bucketed high-throughput customer activity event stream';

-- 4. Product Purchase History (Query: "Fetch recent purchases of a given product_id")
--    Partition Key  : product_id
--    Clustering Keys: purchase_date DESC, order_id DESC, order_item_id ASC
--    Including order_item_id avoids silent overwrites if a product appears twice in one order.
CREATE TABLE IF NOT EXISTS product_purchase_history (
    product_id    text,
    purchase_date date,
    order_id      text,
    order_item_id text,
    category      text,
    product_name  text,
    quantity      int,
    unit_price    decimal,
    line_total    decimal,
    PRIMARY KEY ((product_id), purchase_date, order_id, order_item_id)
) WITH CLUSTERING ORDER BY (purchase_date DESC, order_id DESC, order_item_id ASC)
  AND comment = 'Product-centric purchase history sorted newest first';
