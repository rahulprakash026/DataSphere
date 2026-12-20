-- ==============================================================================
-- Apache Cassandra CRUD Examples (INSERT, SELECT, UPDATE, DELETE)
-- Run: cqlsh -f cassandra/scripts/03_crud_examples.cql
-- ==============================================================================
USE ecommerce_keyspace;

-- 1. INSERT
INSERT INTO customer_orders (
    customer_id, order_date, order_id, order_timestamp,
    city, country, order_status, total_amount, item_count, payment_method, payment_status
) VALUES (
    'CUST_DEMO_01', '2026-12-20', 'ORD_DEMO_001', '2026-12-20 12:30:00+0000',
    'Bengaluru', 'India', 'Processing', 1499.99, 2, 'UPI', 'Success'
);

INSERT INTO order_history (
    order_id, status_timestamp, order_status, payment_status, amount, notes
) VALUES (
    'ORD_DEMO_001', '2026-12-20 12:30:00+0000', 'Processing', 'Success', 1499.99, 'Payment authorized via UPI'
);

-- 2. SELECT (Partition-key scoped query — fast, no ALLOW FILTERING needed!)
SELECT order_id, order_date, order_status, total_amount, payment_method
FROM customer_orders
WHERE customer_id = 'CUST_DEMO_01';

-- 3. UPDATE (Upsert in Cassandra — updates non-key columns)
UPDATE customer_orders
SET order_status = 'Shipped'
WHERE customer_id = 'CUST_DEMO_01'
  AND order_date = '2026-12-20'
  AND order_id = 'ORD_DEMO_001';

SELECT order_id, order_status FROM customer_orders WHERE customer_id = 'CUST_DEMO_01';

-- 4. DELETE (Clean up demo row)
DELETE FROM customer_orders
WHERE customer_id = 'CUST_DEMO_01'
  AND order_date = '2026-12-20'
  AND order_id = 'ORD_DEMO_001';

DELETE FROM order_history WHERE order_id = 'ORD_DEMO_001';
