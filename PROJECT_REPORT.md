# Project Report: End-to-End E-Commerce Big Data Analytics Pipeline

**Course:** Big Data Analytics  
**Architecture:** MongoDB, Hadoop HDFS, Apache Pig, Apache Hive, Apache Spark  
**Domain:** E-Commerce Customer 360 & Sales Performance  

---

## 1. Executive Summary & Problem Statement
Modern e-commerce enterprises process high volumes of streaming semi-structured transactions. Traditional relational databases struggle to scale horizontally while handling data cleansing, complex dimensional aggregations, and machine-learning segmentation. 

This project implements an end-to-end polyglot big data pipeline that:
1. Ingests raw transactional events into **MongoDB**.
2. Stages bulk records into **Hadoop Distributed File System (HDFS)**.
3. Performs ETL and bad-data filtration using **Apache Pig**.
4. Builds a structured data warehouse schema and runs SQL queries with **Apache Hive**.
5. Computes customer lifetime value (CLV) and tier segmentation with **Apache Spark**.
6. Exports analytical customer insights back to **MongoDB** as a serving layer.

---

## 2. System Architecture & Component Mapping

```
[Raw Ingestion]      [Distributed Lake]       [ETL & Cleansing]       [Data Warehouse]      [Advanced Analytics]      [Serving Layer]
   MongoDB     --->     Hadoop HDFS     --->     Apache Pig     --->    Apache Hive   --->     Apache Spark     --->    MongoDB
(Raw JSON/CSV)      (Scalable Storage)        (Sanitation/TSV)         (SQL & Schema)         (ML Segmentation)       (Live Dashboard)
```

| Component | Technology | Role in Architecture |
| :--- | :--- | :--- |
| **Ingestion** | MongoDB | Staging semi-structured JSON order documents. |
| **Storage** | Hadoop HDFS | Distributed fault-tolerant storage for raw and cleaned blocks. |
| **ETL / Cleansing** | Apache Pig | MapReduce data-flow script filtering cancelled orders and invalid prices. |
| **Warehousing** | Apache Hive | Schema-on-Read analytics evaluating revenue per category and payment methods. |
| **Analytics & ML** | Apache Spark | In-memory distributed aggregation and RFM customer tier segmentation. |
| **Serving Layer** | MongoDB | High-speed document serving collection for web applications and BI dashboards. |

---

## 3. Implementation Details & Execution Results

### 3.1 Step 1: Raw Data Ingestion (MongoDB)
* **Action:** 10,000 synthetic transaction records loaded into database `ecommerce_db`, collection `raw_orders`.
* **Sample Record:**
```json
{
  "order_id": "ORD1",
  "customer_id": "CUST823",
  "category": "Clothing",
  "amount": 25.09,
  "payment_type": "Debit_Card",
  "status": "Completed",
  "order_date": "2025-01-20"
}
```
*(Insert Screenshot 1: MongoDB Raw Ingestion terminal output)*

---

### 3.2 Step 2: Hadoop HDFS Staging
* **Action:** Transferred raw transaction file onto HDFS directory `/ecommerce/raw/ecommerce_orders.csv`.
* **HDFS Command:** `hdfs dfs -put ecommerce_orders.csv /ecommerce/raw/`
*(Insert Screenshot 2: HDFS ls command output)*

---

### 3.3 Step 3: Data Cleansing (Apache Pig)
* **Pig Latin Logic:** Filtered out CSV headers, eliminated negative corrupted amounts, and pruned non-completed orders.
* **Metrics:**
  * Input records: 10,000
  * Corrupted / filtered records: ~4,041
  * Cleaned records saved to `/ecommerce/cleaned/orders_clean`: 5,959
*(Insert Screenshot 3: Apache Pig MapReduce execution output)*

---

### 3.4 Step 4: Data Warehousing & HiveQL Queries (Apache Hive)
* **Table Definition:** External table `clean_orders` with Schema-on-Read.
* **Key Analytical Results:**
  1. **Top Revenue Categories:** Beauty ($313k), Electronics ($301k), Home ($301k).
  2. **Top Payment Methods:** UPI (1,560 orders), Credit Card (1,535 orders).
*(Insert Screenshot 4: Hive query results table)*

---

### 3.5 Step 5: Advanced Analytics & Segmentation (Apache Spark)
* **Spark Logic:** Calculated total purchases and cumulative spend per customer, categorizing customers into:
  * **Platinum:** Spend > $2,500
  * **Gold:** Spend between $1,500 and $2,500
  * **Silver:** Spend < $1,500
*(Insert Screenshot 5: Spark top 10 customer segments table)*

---

### 3.6 Step 6: Serving Layer Export (MongoDB)
* **Action:** Exported top 100 high-value customer profile summaries back to MongoDB collection `customer_insights`.
* **Sample Document in Serving Store:**
```json
{
  "customer_id": "CUST103",
  "total_purchases": 14,
  "total_spent": 4491.91,
  "customer_segment": "Platinum"
}
```
*(Insert Screenshot 6: MongoDB serving query output)*

---

## 4. Conclusion
By integrating MongoDB, Hadoop, Pig, Hive, and Spark, this architecture achieves high fault tolerance, clean modularity, and low query latency. Each tool addresses a specific challenge in the data engineering life cycle, delivering an end-to-end Big Data solution.

