-- ==============================================================================
-- Apache Hive Analytical Queries (All 10 Required Business Queries)
-- Database: ecommerce_db
-- ==============================================================================
USE ecommerce_db;

-- Q1: Total Revenue (Completed vs Gross)
SELECT
    COUNT(*)                                                                AS total_orders,
    SUM(CASE WHEN order_status = 'Completed' THEN 1 ELSE 0 END)             AS completed_orders,
    ROUND(SUM(total_amount), 2)                                             AS gross_revenue,
    ROUND(SUM(CASE WHEN order_status = 'Completed' THEN total_amount ELSE 0 END), 2) AS completed_revenue
FROM orders;

-- Q2: Monthly Revenue Trend
SELECT
    order_year,
    order_month,
    CONCAT(CAST(order_year AS STRING), '-', LPAD(CAST(order_month AS STRING), 2, '0')) AS year_month,
    COUNT(*)                                                                AS total_orders,
    ROUND(SUM(CASE WHEN order_status = 'Completed' THEN total_amount ELSE 0 END), 2) AS completed_revenue,
    ROUND(SUM(total_amount), 2)                                             AS gross_revenue
FROM orders
GROUP BY order_year, order_month
ORDER BY order_year, order_month;

-- Q3: Top 10 Products by Revenue
SELECT
    oi.product_id,
    oi.product_name,
    oi.category,
    SUM(oi.quantity)               AS units_sold,
    ROUND(SUM(oi.line_total), 2)   AS total_revenue
FROM order_items oi
JOIN orders o ON oi.order_id = o.order_id
WHERE o.order_status = 'Completed'
GROUP BY oi.product_id, oi.product_name, oi.category
ORDER BY total_revenue DESC
LIMIT 10;

-- Q4: Top 10 Customers by Completed Spend
SELECT
    c.customer_id,
    c.full_name,
    c.city,
    c.country,
    c.loyalty_tier,
    COUNT(o.order_id)              AS completed_orders,
    ROUND(SUM(o.total_amount), 2)  AS total_spent
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.order_status = 'Completed'
GROUP BY c.customer_id, c.full_name, c.city, c.country, c.loyalty_tier
ORDER BY total_spent DESC
LIMIT 10;

-- Q5: City-wise Revenue
SELECT
    city,
    country,
    COUNT(*)                                                                AS total_orders,
    SUM(CASE WHEN order_status = 'Completed' THEN 1 ELSE 0 END)             AS completed_orders,
    ROUND(SUM(CASE WHEN order_status = 'Completed' THEN total_amount ELSE 0 END), 2) AS completed_revenue,
    ROUND(SUM(total_amount), 2)                                             AS gross_revenue
FROM orders
GROUP BY city, country
ORDER BY completed_revenue DESC;

-- Q6: Category-wise Sales Performance
SELECT
    oi.category,
    COUNT(DISTINCT oi.order_id)    AS orders_count,
    SUM(oi.quantity)               AS units_sold,
    ROUND(SUM(oi.line_total), 2)   AS total_revenue,
    ROUND(AVG(oi.unit_price), 2)   AS avg_unit_price
FROM order_items oi
JOIN orders o ON oi.order_id = o.order_id
WHERE o.order_status = 'Completed'
GROUP BY oi.category
ORDER BY total_revenue DESC;

-- Q7: Average Order Value (Overall & by Country)
SELECT
    country,
    COUNT(*)                       AS completed_orders,
    ROUND(SUM(total_amount), 2)    AS completed_revenue,
    ROUND(AVG(total_amount), 2)    AS avg_order_value
FROM orders
WHERE order_status = 'Completed'
GROUP BY country
ORDER BY avg_order_value DESC;

-- Q8: Repeat Customers Analysis
WITH customer_orders AS (
    SELECT
        customer_id,
        COUNT(*) AS completed_order_count,
        SUM(total_amount) AS lifetime_spend
    FROM orders
    WHERE order_status = 'Completed'
    GROUP BY customer_id
)
SELECT
    CASE
        WHEN completed_order_count = 1 THEN 'One-Time'
        WHEN completed_order_count BETWEEN 2 AND 5 THEN 'Repeat (2-5)'
        WHEN completed_order_count BETWEEN 6 AND 11 THEN 'Loyal (6-11)'
        ELSE 'VIP (12+)'
    END AS customer_segment,
    COUNT(*)                        AS customer_count,
    ROUND(SUM(lifetime_spend), 2)   AS segment_revenue,
    ROUND(AVG(lifetime_spend), 2)   AS avg_lifetime_spend
FROM customer_orders
GROUP BY
    CASE
        WHEN completed_order_count = 1 THEN 'One-Time'
        WHEN completed_order_count BETWEEN 2 AND 5 THEN 'Repeat (2-5)'
        WHEN completed_order_count BETWEEN 6 AND 11 THEN 'Loyal (6-11)'
        ELSE 'VIP (12+)'
    END
ORDER BY segment_revenue DESC;

-- Q9: Payment Method Distribution
SELECT
    payment_method,
    COUNT(*)                                                                AS tx_count,
    SUM(CASE WHEN payment_status = 'Success' THEN 1 ELSE 0 END)             AS success_count,
    SUM(CASE WHEN payment_status = 'Failed' THEN 1 ELSE 0 END)              AS failed_count,
    SUM(CASE WHEN payment_status = 'Refunded' THEN 1 ELSE 0 END)            AS refunded_count,
    ROUND(SUM(amount), 2)                                                   AS total_amount,
    ROUND(100.0 * SUM(CASE WHEN payment_status = 'Success' THEN 1 ELSE 0 END) / COUNT(*), 2) AS success_rate_pct
FROM payments
GROUP BY payment_method
ORDER BY total_amount DESC;

-- Q10: Cancelled vs Completed Orders (Order Status Breakdown)
SELECT
    order_status,
    COUNT(*)                                                                AS order_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)                      AS order_share_pct,
    ROUND(SUM(total_amount), 2)                                             AS order_value
FROM orders
GROUP BY order_status
ORDER BY order_count DESC;
