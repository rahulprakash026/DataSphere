-- ==============================================================================
-- Populate Optimized Partitioned ORC Tables from External CSV Staging Tables
-- ==============================================================================
USE ecommerce_db;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.optimize.sort.dynamic.partition=true;
SET hive.exec.max.dynamic.partitions=2000;
SET hive.exec.max.dynamic.partitions.pernode=1000;

INSERT OVERWRITE TABLE customers
SELECT
    customer_id,
    first_name,
    last_name,
    full_name,
    email,
    phone,
    city,
    state,
    country,
    CAST(signup_date AS DATE),
    loyalty_tier
FROM customers_raw;

INSERT OVERWRITE TABLE products
SELECT
    product_id,
    product_name,
    category,
    sub_category,
    brand,
    CAST(unit_price AS DECIMAL(10,2)),
    CAST(cost_price AS DECIMAL(10,2)),
    CAST(stock_qty AS INT),
    CAST(rating_avg AS DECIMAL(3,1)),
    CAST(created_date AS DATE)
FROM products_raw;

INSERT OVERWRITE TABLE orders PARTITION (order_year, order_month)
SELECT
    order_id,
    customer_id,
    CAST(order_date AS DATE),
    CAST(order_timestamp AS TIMESTAMP),
    city,
    country,
    order_status,
    CAST(total_amount AS DECIMAL(12,2)),
    CAST(item_count AS INT),
    payment_method,
    payment_status,
    YEAR(CAST(order_date AS DATE))  AS order_year,
    MONTH(CAST(order_date AS DATE)) AS order_month
FROM orders_raw;

INSERT OVERWRITE TABLE order_items PARTITION (order_year)
SELECT
    order_item_id,
    order_id,
    product_id,
    category,
    product_name,
    CAST(quantity AS INT),
    CAST(unit_price AS DECIMAL(10,2)),
    CAST(line_total AS DECIMAL(12,2)),
    CAST(order_date AS DATE),
    YEAR(CAST(order_date AS DATE)) AS order_year
FROM order_items_raw;

INSERT OVERWRITE TABLE payments
SELECT
    payment_id,
    order_id,
    customer_id,
    CAST(payment_date AS DATE),
    payment_method,
    payment_status,
    CAST(amount AS DECIMAL(12,2)),
    transaction_ref
FROM payments_raw;

INSERT OVERWRITE TABLE reviews
SELECT
    review_id,
    order_id,
    product_id,
    customer_id,
    CAST(rating AS INT),
    review_title,
    review_comment,
    CAST(review_date AS DATE),
    CASE WHEN LOWER(verified_purchase) = 'true' THEN TRUE ELSE FALSE END
FROM reviews_raw;

-- Gather statistics for Cost-Based Optimizer (CBO)
ANALYZE TABLE customers COMPUTE STATISTICS;
ANALYZE TABLE products COMPUTE STATISTICS;
ANALYZE TABLE orders COMPUTE STATISTICS;
ANALYZE TABLE order_items COMPUTE STATISTICS;
ANALYZE TABLE payments COMPUTE STATISTICS;
ANALYZE TABLE reviews COMPUTE STATISTICS;
