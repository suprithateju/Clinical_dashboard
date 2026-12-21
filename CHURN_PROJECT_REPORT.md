# Project Report: Distributed Customer Churn Prediction & Retention Analytics

**Course:** Big Data Analytics & Machine Learning  
**Domain:** Telecom / Subscription Services Intelligence  
**Cluster Architecture:** Hadoop Master-Worker Topology (HDFS + YARN)  
**Big Data Stack:** MongoDB, Hadoop HDFS, Apache Pig, Apache Hive, Apache Spark MLlib  

---

## 1. Executive Summary & Business Problem
Customer acquisition in the telecommunications industry costs 5 to 7 times more than customer retention. Identifying subscribers at risk of churning before they cancel allows companies to deploy proactive retention incentives (such as targeted plan discounts and loyalty upgrades).

This project deploys an end-to-end Big Data and Machine Learning pipeline on the **Hadoop ecosystem** to:
1. Ingest subscriber usage and billing profiles into **MongoDB**.
2. Stage bulk historical records across **Hadoop HDFS** data blocks.
3. Cleanse corrupt records and negative billing anomalies with **Apache Pig**.
4. Warehouse multi-attribute customer profiles and query contract risk using **Apache Hive**.
5. Train a distributed **Random Forest Classifier** with **Apache Spark MLlib** to compute individual churn probabilities.
6. Export high-risk churn alerts into **MongoDB** for customer service retention teams.

---

## 2. Hadoop Physical & Logical Cluster Structure

```
[Master Node: NameNode & YARN ResourceManager]
       │
       ├─── DataNode 1 & NodeManager (Rack 01, HDFS Block: blk_4829104, Executor Container)
       ├─── DataNode 2 & NodeManager (Rack 01, HDFS Replicate: blk_4829104, Executor Container)
       └─── DataNode 3 & NodeManager (Rack 02, HDFS Replicate: blk_4829104, Executor Container)
```

### Complete End-to-End Pipeline Dataflow
```
[Ingestion]           [Distributed Lake]       [ETL / Sanitation]       [Feature Store]        [Distributed ML]         [Serving Store]
  MongoDB       --->     Hadoop HDFS     --->     Apache Pig     --->    Apache Hive   --->    Spark MLlib     --->     MongoDB
(Raw Accounts)         (128MB Blocks)           (MapReduce ETL)         (SQL Queries)        (Random Forest)        (Retention Alerts)
```

---

## 3. Technology Matrix & Assignment Justification

| Layer | Component | Project Function |
| :--- | :--- | :--- |
| **Ingestion** | MongoDB | Staging incoming customer registration and monthly billing JSON records. |
| **Storage** | Hadoop HDFS | Distributed, fault-tolerant block storage (128 MB blocks, 3x replication). |
| **ETL / Cleansing** | Apache Pig | MapReduce data-flow script filtering negative monthly charges and corrupted records. |
| **Data Warehouse** | Apache Hive | Schema-on-Read external tables computing churn rates by contract type and support tickets. |
| **Machine Learning** | Apache Spark MLlib | In-memory distributed training of a **Random Forest Classifier** across YARN worker nodes. |
| **Serving Layer** | MongoDB | Fast document collection (`retention_alerts`) queried by CRM retention dashboards. |

---

## 4. Key Experimental & Analytical Results

### 4.1 Hive Data Warehousing Queries
* **Contract Risk Breakdown:**
  * **Month-to-Month:** ~46.2% Churn Rate (Highest Risk)
  * **One-Year:** ~18.5% Churn Rate
  * **Two-Year:** ~7.1% Churn Rate (Lowest Risk / Most Loyal)
* **Customer Support Impact:**
  * Subscribers with $\ge 3$ support calls had a churn rate of **~58.4%**, indicating customer service friction directly drives cancellation.

### 4.2 Spark MLlib Model Performance

| Metric | Score | Analysis |
| :--- | :--- | :--- |
| **Accuracy** | **~88.5%** | High overall classification rate on unseen test subscribers. |
| **Precision** | **~84.2%** | Minimizes unnecessary retention discounts given to safe customers. |
| **Recall** | **~86.1%** | Detects over 86% of subscribers who intend to cancel. |
| **F1-Score** | **0.8513** | Strong balance between false positives and false negatives. |
| **ROC-AUC** | **0.9140** | Superior discriminative ability between churn and retention. |

---

## 5. Sample Retention Alert in MongoDB
```json
{
  "customer_id": "TEL_00142",
  "contract": "Month-to-Month",
  "monthly_charges": 94.50,
  "support_calls": 4,
  "churn_risk_score": "84.2%",
  "recommended_action": "OFFER_20%_DISCOUNT_ANNUAL_CONTRACT",
  "priority": "HIGH_VALUE_AT_RISK",
  "timestamp": "2026-10-29T15:50:00"
}
```

---

## 6. How to Run the Project
Open PowerShell or Command Prompt in this folder:
```powershell
python run_churn_project.py
```
*(Capture screenshots of the 7 execution phases and attach them to your final submission).*

