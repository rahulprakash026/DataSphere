-- ==============================================================================
-- Apache Hive External Staging Tables (CSV on HDFS) + Optimized ORC Tables
-- Compatible with Apache Hive 3.x and Hive 4.0.0
-- ==============================================================================
USE ecommerce_db;

-- 1. Customers (External CSV Table)
CREATE EXTERNAL TABLE IF NOT EXISTS customers_raw (
    customer_id   STRING,
    first_name    STRING,
    last_name     STRING,
    full_name     STRING,
    email         STRING,
    phone         STRING,
    city          STRING,
    state         STRING,
    country       STRING,
    signup_date   DATE,
    loyalty_tier  STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar"     = "\"",
    "escapeChar"    = "\\"
)
STORED AS TEXTFILE
LOCATION '/ecommerce/raw/customers'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 2. Products (External CSV Table)
CREATE EXTERNAL TABLE IF NOT EXISTS products_raw (
    product_id    STRING,
    product_name  STRING,
    category      STRING,
    sub_category  STRING,
    brand         STRING,
    unit_price    DOUBLE,
    cost_price    DOUBLE,
    stock_qty     INT,
    rating_avg    DOUBLE,
    created_date  DATE
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar"     = "\"",
    "escapeChar"    = "\\"
)
STORED AS TEXTFILE
LOCATION '/ecommerce/raw/products'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 3. Orders (External CSV Table)
CREATE EXTERNAL TABLE IF NOT EXISTS orders_raw (
    order_id         STRING,
    customer_id      STRING,
    order_date       DATE,
    order_timestamp  STRING,
    city             STRING,
    country          STRING,
    order_status     STRING,
    total_amount     DOUBLE,
    item_count       INT,
    payment_method   STRING,
    payment_status   STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar"     = "\"",
    "escapeChar"    = "\\"
)
STORED AS TEXTFILE
LOCATION '/ecommerce/raw/orders'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 4. Order Items (External CSV Table)
CREATE EXTERNAL TABLE IF NOT EXISTS order_items_raw (
    order_item_id  STRING,
    order_id       STRING,
    product_id     STRING,
    category       STRING,
    product_name   STRING,
    quantity       INT,
    unit_price     DOUBLE,
    line_total     DOUBLE,
    order_date     DATE
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar"     = "\"",
    "escapeChar"    = "\\"
)
STORED AS TEXTFILE
LOCATION '/ecommerce/raw/order_items'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 5. Payments (External CSV Table)
CREATE EXTERNAL TABLE IF NOT EXISTS payments_raw (
    payment_id       STRING,
    order_id         STRING,
    customer_id      STRING,
    payment_date     DATE,
    payment_method   STRING,
    payment_status   STRING,
    amount           DOUBLE,
    transaction_ref  STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar"     = "\"",
    "escapeChar"    = "\\"
)
STORED AS TEXTFILE
LOCATION '/ecommerce/raw/payments'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 6. Reviews (External CSV Table)
CREATE EXTERNAL TABLE IF NOT EXISTS reviews_raw (
    review_id          STRING,
    order_id           STRING,
    product_id         STRING,
    customer_id        STRING,
    rating             INT,
    review_title       STRING,
    review_comment     STRING,
    review_date        DATE,
    verified_purchase  STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar"     = "\"",
    "escapeChar"    = "\\"
)
STORED AS TEXTFILE
LOCATION '/ecommerce/raw/reviews'
TBLPROPERTIES ('skip.header.line.count'='1');

-- ==============================================================================
-- Production-Grade Columnar ORC Tables (Typed & Partitioned for Fast Analytics)
-- ==============================================================================

CREATE TABLE IF NOT EXISTS customers (
    customer_id   STRING,
    first_name    STRING,
    last_name     STRING,
    full_name     STRING,
    email         STRING,
    phone         STRING,
    city          STRING,
    state         STRING,
    country       STRING,
    signup_date   DATE,
    loyalty_tier  STRING
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS products (
    product_id    STRING,
    product_name  STRING,
    category      STRING,
    sub_category  STRING,
    brand         STRING,
    unit_price    DECIMAL(10, 2),
    cost_price    DECIMAL(10, 2),
    stock_qty     INT,
    rating_avg    DECIMAL(3, 1),
    created_date  DATE
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS orders (
    order_id         STRING,
    customer_id      STRING,
    order_date       DATE,
    order_timestamp  TIMESTAMP,
    city             STRING,
    country          STRING,
    order_status     STRING,
    total_amount     DECIMAL(12, 2),
    item_count       INT,
    payment_method   STRING,
    payment_status   STRING
)
PARTITIONED BY (order_year INT, order_month INT)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS order_items (
    order_item_id  STRING,
    order_id       STRING,
    product_id     STRING,
    category       STRING,
    product_name   STRING,
    quantity       INT,
    unit_price     DECIMAL(10, 2),
    line_total     DECIMAL(12, 2),
    order_date     DATE
)
PARTITIONED BY (order_year INT)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS payments (
    payment_id       STRING,
    order_id         STRING,
    customer_id      STRING,
    payment_date     DATE,
    payment_method   STRING,
    payment_status   STRING,
    amount           DECIMAL(12, 2),
    transaction_ref  STRING
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

CREATE TABLE IF NOT EXISTS reviews (
    review_id          STRING,
    order_id           STRING,
    product_id         STRING,
    customer_id        STRING,
    rating             INT,
    review_title       STRING,
    review_comment     STRING,
    review_date        DATE,
    verified_purchase  BOOLEAN
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');
