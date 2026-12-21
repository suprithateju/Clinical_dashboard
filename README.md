# E-Commerce Big Data Analytics Project

This project implements an end-to-end Big Data pipeline combining **MongoDB, Hadoop (HDFS), Apache Pig, Apache Hive, and Apache Spark**.

---

## Architecture Flow
```
[Raw Ingestion]      [Distributed Lake]       [ETL & Cleansing]       [Data Warehouse]      [Advanced Analytics]      [Serving Layer]
   MongoDB     --->     Hadoop HDFS     --->     Apache Pig     --->    Apache Hive   --->     Apache Spark     --->    MongoDB
(Raw JSON/CSV)      (Scalable Storage)        (Sanitation/TSV)         (SQL & Schema)         (ML Segmentation)       (Live Dashboard)
```

---

## Execution Guide (Run Step-by-Step)

### Step 1: Generate Dataset
```bash
python generate_data.py
```
*Creates `ecommerce_orders.csv` with 10,000 synthetic transactions.*

### Step 2: Ingest into MongoDB (Landing Zone)
```bash
mongoimport --db ecommerce_db --collection raw_orders --type csv --headerline --file ecommerce_orders.csv
```
*Verify in Mongo shell: `use ecommerce_db; db.raw_orders.countDocuments();`*

### Step 3: Stage in Hadoop HDFS
```bash
hdfs dfs -mkdir -p /ecommerce/raw
hdfs dfs -mkdir -p /ecommerce/cleaned
hdfs dfs -put ecommerce_orders.csv /ecommerce/raw/
hdfs dfs -ls /ecommerce/raw/
```

### Step 4: Cleanse with Apache Pig
```bash
pig -x mapreduce clean_data.pig
```
*(If running in local single-node mode: `pig -x local clean_data.pig`)*

### Step 5: Warehouse & Query with Apache Hive
```bash
hive -f analytics.hql
```

### Step 6: Advanced Processing with Apache Spark
```bash
spark-submit spark_processing.py
```

### Step 7: Verify Serving Layer in MongoDB
```bash
mongosh
# Inside mongosh:
use ecommerce_db;
db.customer_insights.find().limit(5).pretty();
```

