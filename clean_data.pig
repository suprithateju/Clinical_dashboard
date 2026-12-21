-- ==============================================================================
-- clean_data.pig: Data Ingestion and Cleansing using Apache Pig
-- ==============================================================================

-- 1. Load raw CSV data from HDFS
raw_orders = LOAD '/ecommerce/raw/ecommerce_orders.csv' USING PigStorage(',') 
    AS (
        order_id:chararray, 
        customer_id:chararray, 
        category:chararray, 
        amount:double, 
        payment_type:chararray, 
        status:chararray, 
        order_date:chararray
    );

-- 2. Filter out CSV header row
no_header = FILTER raw_orders BY order_id != 'order_id';

-- 3. Data Sanitation: Keep only Completed orders with positive non-zero amounts
valid_orders = FILTER no_header BY status == 'Completed' AND amount > 0.0;

-- 4. Store cleansed output into HDFS as Tab-Separated Values (TSV)
STORE valid_orders INTO '/ecommerce/cleaned/orders_clean' USING PigStorage('\t');

