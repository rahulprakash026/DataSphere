-- ==============================================================================
-- Apache Hive Database Creation
-- Database: ecommerce_db
-- ==============================================================================
CREATE DATABASE IF NOT EXISTS ecommerce_db
COMMENT 'E-Commerce Big Data Analytics Warehouse backed by HDFS'
LOCATION '/ecommerce/analytics/ecommerce_db';

USE ecommerce_db;
