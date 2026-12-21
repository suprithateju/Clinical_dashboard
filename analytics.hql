-- ==============================================================================
-- analytics.hql: Data Warehousing and Analytical Querying with Apache Hive
-- ==============================================================================

CREATE DATABASE IF NOT EXISTS ecommerce_analytics;
USE ecommerce_analytics;

-- 1. Create External Table pointing to Pig cleansed HDFS location
CREATE EXTERNAL TABLE IF NOT EXISTS clean_orders (
    order_id STRING,
    customer_id STRING,
    category STRING,
    amount DOUBLE,
    payment_type STRING,
    status STRING,
    order_date STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
LOCATION '/ecommerce/cleaned/orders_clean';

-- 2. Business Metric 1: Total Revenue and Total Orders per Category
SELECT 
    category, 
    COUNT(order_id) AS total_orders, 
    ROUND(SUM(amount), 2) AS total_revenue
FROM clean_orders
GROUP BY category
ORDER BY total_revenue DESC;

-- 3. Business Metric 2: Payment Gateway Distribution
SELECT 
    payment_type, 
    COUNT(*) AS transaction_count,
    ROUND(SUM(amount), 2) AS total_volume
FROM clean_orders
GROUP BY payment_type
ORDER BY transaction_count DESC;

