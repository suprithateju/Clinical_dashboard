<<<<<<< Updated upstream
# MetroHealth CDSS: 30-Day Readmission Risk Dashboard

![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![Flask](https://img.shields.io/badge/Flask-REST_API-000000?logo=flask&logoColor=white)
![Hadoop](https://img.shields.io/badge/Hadoop-HDFS%20%7C%20YARN-66CCFF?logo=apachehadoop&logoColor=black)
![Spark](https://img.shields.io/badge/Spark-MLlib-E25A1C?logo=apachespark&logoColor=white)
![Hive](https://img.shields.io/badge/Hive-Analytics-FDEE21?logo=apachehive&logoColor=black)
![Pig](https://img.shields.io/badge/Pig-ETL-F5A9B8)
![MongoDB](https://img.shields.io/badge/MongoDB-Ingestion-47A248?logo=mongodb&logoColor=white)
![Tailwind CSS](https://img.shields.io/badge/Tailwind_CSS-UI-06B6D4?logo=tailwindcss&logoColor=white)
![Chart.js](https://img.shields.io/badge/Chart.js-Visualization-FF6384?logo=chartdotjs&logoColor=white)
=======
# E-Commerce Big Data Analytics Pipeline

An end-to-end Big Data processing and analytics pipeline built with **MongoDB**, **Hadoop (HDFS)**, **Apache Pig**, **Apache Hive**, and **Apache Spark (PySpark)**.

This project simulates a realistic retail data workflow: it generates synthetic e-commerce order data (including intentionally corrupted records), lands raw data in MongoDB and HDFS, cleans and validates it using Pig, warehouses it for SQL reporting in Hive, segments customers by Customer Lifetime Value (CLV) using Spark, and writes top customer insights back to MongoDB as a serving layer.

![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-47A248?logo=mongodb&logoColor=white)
![Apache Hadoop](https://img.shields.io/badge/Apache%20Hadoop-HDFS-66CCFF?logo=apachehadoop&logoColor=black)
![Apache Pig](https://img.shields.io/badge/Apache%20Pig-ETL-E87E04)
![Apache Hive](https://img.shields.io/badge/Apache%20Hive-FDEE21?logo=apachehive&logoColor=black)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)
>>>>>>> Stashed changes

A clinical decision support prototype for 30-day hospital readmission risk. It pairs a Flask-served web dashboard with a Hadoop pipeline (Pig, Hive, Spark MLlib) over 2,500 synthetic patient records.

<<<<<<< Updated upstream
> **Note:** Academic prototype using synthetic data. The dashboard's model metrics, cluster status, analytics charts and risk scores are demo values, not live model output. Not for clinical use.

## Key Features

- **Triage dashboard:** KPI cards, diagnosis and glucose charts, and a patient risk list with intervention dispatch.
- **REST API:** Flask endpoints for status, KPIs, analytics, patients and interventions.
- **ETL:** Pig removes header rows and records with invalid stay length or medication count.
- **Warehousing:** Hive external table with readmission rates by diagnosis and glucose level.
- **ML:** Spark MLlib Random Forest (30 trees, depth 6, 80/20 split).
- **Local simulation:** Pure-Python walkthrough of the pipeline, no cluster required.

## Architecture

```text
CSV ─► HDFS ─► Pig (cleanse) ─┬─► Hive (analytics)
                              └─► Spark MLlib ─► HDFS (high-risk alerts, JSON)

CSV ─► Flask API ─► Web Dashboard
=======
## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Dataset Details](#dataset-details)
- [Data Flow Summary](#data-flow-summary)
- [Prerequisites](#prerequisites)
- [Step-by-Step Execution Guide](#step-by-step-execution-guide)
- [Re-Running the Pipeline Safely](#re-running-the-pipeline-safely)
- [Troubleshooting](#troubleshooting)
- [Future Enhancements](#future-enhancements)
- [License](#license)

---

## Project Overview

E-commerce platforms generate high-volume transactional data that often contains cancelled orders, refunds, headers, or invalid values. This project demonstrates how multiple ecosystem tools work together to turn raw transactions into actionable customer insights:

- **Synthetic Data Generation (`Python`)** — Produces 10,000 realistic e-commerce orders with controlled dirty data (`amount = -10.0`) so data-quality filtering can be demonstrated end to end.
- **Landing Zone (`MongoDB`)** — Stores raw ingested CSV records as documents in `ecommerce_db.raw_orders`.
- **Distributed Storage (`Hadoop HDFS`)** — Acts as the data lake separating raw (`/ecommerce/raw`) and cleansed (`/ecommerce/cleaned`) zones.
- **ETL & Cleansing (`Apache Pig`)** — Strips CSV headers, removes non-completed orders and negative/zero amounts, and outputs clean tab-separated (TSV) records.
- **Data Warehousing & Reporting (`Apache Hive`)** — Exposes cleansed HDFS data as a queryable SQL external table (`ecommerce_analytics.clean_orders`) for business KPIs.
- **Customer Segmentation (`Apache Spark / PySpark`)** — Aggregates order frequency and spend per customer, classifies customers into **Platinum**, **Gold**, and **Silver** CLV tiers, and exports the top 100 customers to the MongoDB serving layer (`ecommerce_db.customer_insights`).

---

## Architecture

### Visual Pipeline

```mermaid
flowchart LR
    A["generate_data.py<br/>(10,000 synthetic orders)"] --> B["ecommerce_orders.csv"]
    B -->|"mongoimport"| C["MongoDB Landing Zone<br/>(ecommerce_db.raw_orders)"]
    B -->|"hdfs dfs -put"| D["Hadoop HDFS Raw Zone<br/>(/ecommerce/raw)"]
    D -->|"clean_data.pig"| E["Apache Pig ETL<br/>(Filter & Sanitize)"]
    E -->|"TSV output"| F["Hadoop HDFS Clean Zone<br/>(/ecommerce/cleaned/orders_clean)"]
    F -->|"analytics.hql"| G["Apache Hive Warehouse<br/>(clean_orders table)"]
    F -->|"spark_processing.py"| H["Apache Spark / PySpark<br/>(CLV Segmentation)"]
    H -->|"pymongo export<br/>(Top 100 customers)"| I["MongoDB Serving Layer<br/>(ecommerce_db.customer_insights)"]
```

### Text Overview

```text
[Raw Data]          [Landing / Lake]        [ETL & Cleansing]      [Warehouse & ML]         [Serving Layer]
CSV (Python)  --->  MongoDB (raw_orders)    Apache Pig       --->  Apache Hive (SQL)        MongoDB
              --->  HDFS (/ecommerce/raw)   (Clean TSV)      --->  Apache Spark (CLV) --->  (customer_insights)
>>>>>>> Stashed changes
```

The dashboard reads the local CSV and is not yet connected to the Spark output.

<<<<<<< Updated upstream
## Tech Stack

| Layer | Technology |
|---|---|
| Frontend | HTML, JavaScript, Tailwind CSS, Chart.js, Font Awesome |
| Backend | Python, Flask |
| Storage | Hadoop HDFS, MongoDB (raw ingestion) |
| Processing | Apache Pig, Apache Hive, YARN |
| Machine Learning | Apache Spark MLlib (PySpark) |

## Installation
=======
## Project Structure

```text
.
├── generate_data.py        # Generates 10,000 synthetic orders into ecommerce_orders.csv
├── ecommerce_orders.csv    # Raw dataset (header + 10,000 rows, including 100 dirty rows)
├── clean_data.pig          # Apache Pig ETL script to sanitize raw CSV into clean TSV
├── analytics.hql           # Apache Hive DDL & business analytics SQL queries
├── spark_processing.py     # PySpark aggregation, CLV tiering, and MongoDB export script
└── README.md               # Project documentation
```

| File | Role |
| :--- | :--- |
| `generate_data.py` | Uses Python's standard library (`csv`, `random`, `datetime`) to generate `ecommerce_orders.csv`. Injects invalid negative amounts (`-10.0`) on every 100th row to test cleansing. |
| `ecommerce_orders.csv` | Generated raw CSV file consumed by both `mongoimport` and HDFS staging. |
| `clean_data.pig` | Reads `/ecommerce/raw/ecommerce_orders.csv`, drops the header row, keeps only `Completed` orders with `amount > 0.0`, and writes TSV files to `/ecommerce/cleaned/orders_clean`. |
| `analytics.hql` | Creates the `ecommerce_analytics` database, registers an external table `clean_orders` over the Pig output, and runs revenue and payment-method reports. |
| `spark_processing.py` | Runs a PySpark job named `EcommerceCustomerAnalytics` to compute per-customer purchase counts and spend, assigns CLV tiers, prints the top 10 customers, and writes the top 100 to MongoDB. |

---

## Dataset Details

`generate_data.py` outputs **10,001 lines** (1 header row + **10,000 transaction rows**).

### Schema

| Column | Type | Possible Values / Range | Notes |
| :--- | :--- | :--- | :--- |
| `order_id` | `string` | `ORD1` – `ORD10000` | Sequential unique order ID |
| `customer_id` | `string` | `CUST100` – `CUST999` | Randomly selected (900 possible customers) |
| `category` | `string` | `Electronics`, `Clothing`, `Home`, `Books`, `Beauty` | Uniformly random |
| `amount` | `double` | `10.00` – `500.00` (rounded to 2 decimals) | Every 100th order (`i % 100 == 0`) is intentionally set to `-10.0` (100 dirty rows total) |
| `payment_type` | `string` | `Credit_Card`, `Debit_Card`, `UPI`, `PayPal` | Uniformly random |
| `status` | `string` | `Completed`, `Cancelled`, `Refunded` | Weighted: **60%** `Completed`, **20%** `Cancelled`, **20%** `Refunded` |
| `order_date` | `string` | `2025-01-01` – `2025-10-28` (`YYYY-MM-DD`) | `2025-01-01` plus random `0` to `300` days |

### Sample Records

Excerpt from `ecommerce_orders.csv` showing valid orders, non-completed orders, and intentionally dirty rows:

```csv
order_id,customer_id,category,amount,payment_type,status,order_date
ORD1,CUST823,Clothing,25.09,Debit_Card,Completed,2025-01-20
ORD2,CUST272,Electronics,359.46,Credit_Card,Refunded,2025-07-13
ORD3,CUST679,Clothing,256.02,UPI,Completed,2025-10-23
ORD100,CUST721,Beauty,-10.0,PayPal,Cancelled,2025-06-26
ORD200,CUST885,Beauty,-10.0,PayPal,Completed,2025-04-06
```

> Notice `ORD200`: even though its status is `Completed`, its amount is `-10.0`, so `clean_data.pig` removes it during cleansing.

---

## Data Flow Summary

| Stage | Tool | Input | Processing / Filter | Output |
| :--- | :--- | :--- | :--- | :--- |
| 1. Generate | Python (`generate_data.py`) | None | Synthesizes 10,000 orders + 100 dirty rows | `ecommerce_orders.csv` |
| 2. Land | MongoDB (`mongoimport`) | `ecommerce_orders.csv` | Imports CSV rows as JSON documents | `ecommerce_db.raw_orders` |
| 3. Stage | Hadoop HDFS (`hdfs dfs`) | `ecommerce_orders.csv` | Copies raw dataset to distributed lake | `/ecommerce/raw/ecommerce_orders.csv` |
| 4. Cleanse | Apache Pig (`clean_data.pig`) | `/ecommerce/raw/ecommerce_orders.csv` | Drops header; keeps `status == 'Completed'` and `amount > 0.0` | `/ecommerce/cleaned/orders_clean` (TSV) |
| 5. Warehouse | Apache Hive (`analytics.hql`) | `/ecommerce/cleaned/orders_clean` | External table `clean_orders`; category & payment aggregations | `ecommerce_analytics.clean_orders` + query results |
| 6. Segment | Apache Spark (`spark_processing.py`) | `/ecommerce/cleaned/orders_clean` | Groups by `customer_id`; assigns CLV tier (`Platinum` / `Gold` / `Silver`) | Console Top 10 + `ecommerce_db.customer_insights` (Top 100) |
| 7. Serve | MongoDB (`mongosh`) | `ecommerce_db.customer_insights` | Ready for dashboards, APIs, or reporting queries | Queryable customer insights |

---

## Prerequisites

Ensure the following software is installed and the required services (HDFS, Hive metastore if used, and MongoDB) are running before executing the pipeline:

- **Python 3.x** (no external packages required for `generate_data.py`)
- **PyMongo** (required by `spark_processing.py` for MongoDB export):
  ```bash
  pip install pymongo
  ```
- **MongoDB Server** running at `mongodb://localhost:27017/`
- **MongoDB Database Tools** (`mongoimport`) and **MongoDB Shell** (`mongosh`)
- **Apache Hadoop (HDFS)** with daemons started (`start-dfs.sh` on Linux/WSL or equivalent on your environment)
- **Apache Pig**
- **Apache Hive**
- **Apache Spark** (`spark-submit` with PySpark configured)

---

## Step-by-Step Execution Guide

Run the following commands from the project root directory.

### Step 1: Generate the Synthetic Dataset
>>>>>>> Stashed changes

```bash
git clone https://github.com/suprithateju/Clinical_dashboard.git
cd Clinical_dashboard
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install flask
```

<<<<<<< Updated upstream
## Usage

### Run the dashboard
=======
**Expected output:**
```text
Generated ecommerce_orders.csv with 10,000 rows successfully.
```

> **Note:** An `ecommerce_orders.csv` file is already included in the project; re-run this step only if you want a freshly randomized dataset.

---

### Step 2: Ingest Raw Data into MongoDB (Landing Zone)

Load the raw CSV into the `raw_orders` collection inside the `ecommerce_db` database:
>>>>>>> Stashed changes

```bash
python backend_server.py
```

<<<<<<< Updated upstream
Open `http://127.0.0.1:5000/`. An internet connection is needed for CDN assets.

### Run the local simulation
=======
**Verify the import:**

```bash
mongosh
```

```javascript
use ecommerce_db;
db.raw_orders.countDocuments();
```

You should see `10000` documents.

---

### Step 3: Stage Raw Data in Hadoop HDFS

Create the raw and cleaned HDFS directories, upload the CSV, and confirm it is present:
>>>>>>> Stashed changes

```bash
python run_healthcare_project.py
```

<<<<<<< Updated upstream
This regenerates `hospital_readmissions.csv` and prints simulated pipeline stages.

### Deploy to a Hadoop cluster

Requires configured HDFS, YARN, Pig, Hive and Spark (with NumPy for PySpark ML). `mongoimport` is optional.
=======
---

### Step 4: Cleanse Data with Apache Pig

Run the ETL script to remove the header, cancelled/refunded orders, and invalid negative/zero amounts:
>>>>>>> Stashed changes

```bash
chmod +x deploy_to_hadoop.sh
./deploy_to_hadoop.sh
```

<<<<<<< Updated upstream
## API Reference

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/v1/status` | Service and cluster status |
| GET | `/api/v1/kpi` | Summary metrics |
| GET | `/api/v1/analytics/diagnosis` | Readmission rate by diagnosis |
| GET | `/api/v1/analytics/glucose` | Readmission rate by glucose level |
| GET | `/api/v1/patients` | First 30 patients with risk tiers |
| POST | `/api/v1/intervene` | Dispatch an intervention (stored in memory) |
=======
*(If you are running Pig in local single-node mode without YARN/MapReduce, use:)*

```bash
pig -x local clean_data.pig
```

**What `clean_data.pig` does:**
1. Loads `/ecommerce/raw/ecommerce_orders.csv` via `PigStorage(',')` with typed fields.
2. Filters out the header row (`order_id != 'order_id'`).
3. Retains only valid completed purchases (`status == 'Completed' AND amount > 0.0`).
4. Saves the result as **tab-separated values (TSV)** in `/ecommerce/cleaned/orders_clean`.

**Verify the cleaned output in HDFS:**

```bash
hdfs dfs -ls /ecommerce/cleaned/orders_clean
hdfs dfs -cat /ecommerce/cleaned/orders_clean/part-* | head -n 5
```

---

### Step 5: Warehouse & Analyze with Apache Hive

Execute the HiveQL script to register the external table and compute core business metrics:
>>>>>>> Stashed changes

```bash
curl -X POST http://127.0.0.1:5000/api/v1/intervene \
  -H "Content-Type: application/json" \
  -d '{"patient_id": "PAT_00001"}'
```

<<<<<<< Updated upstream
## Project Structure

```text
├── backend_server.py             # Flask API and UI server
├── clinical_dashboard.html       # Dashboard frontend
├── run_healthcare_project.py     # Data generator and local simulation
├── clean_ehr.pig                 # ETL
├── hive_analytics.hql            # Warehouse queries
├── spark_mllib_readmission.py    # Model training
├── deploy_to_hadoop.sh           # Cluster deployment
└── hospital_readmissions.csv     # Synthetic dataset
```


=======
**What `analytics.hql` does:**
1. Creates database `ecommerce_analytics` (if it does not exist) and switches to it.
2. Creates an **external table** `clean_orders` pointing directly to `/ecommerce/cleaned/orders_clean` (no data duplication — dropping the table keeps the HDFS files intact).
3. Runs two analytical reports:

   - **Revenue & Orders by Category** (sorted by highest revenue):
     ```sql
     SELECT
         category,
         COUNT(order_id) AS total_orders,
         ROUND(SUM(amount), 2) AS total_revenue
     FROM clean_orders
     GROUP BY category
     ORDER BY total_revenue DESC;
     ```

   - **Payment Gateway Distribution** (sorted by transaction count):
     ```sql
     SELECT
         payment_type,
         COUNT(*) AS transaction_count,
         ROUND(SUM(amount), 2) AS total_volume
     FROM clean_orders
     GROUP BY payment_type
     ORDER BY transaction_count DESC;
     ```

---

### Step 6: Customer Segmentation with Apache Spark

Submit the PySpark job to calculate per-customer spend, assign CLV tiers, and push the top 100 customers to MongoDB:

```bash
spark-submit spark_processing.py
```

**What `spark_processing.py` does:**
1. Starts a Spark session named `EcommerceCustomerAnalytics` with log level set to `WARN`.
2. Reads `/ecommerce/cleaned/orders_clean` from HDFS as TSV with schema inference enabled.
3. Aggregates each customer's `total_purchases` and rounded `total_spent`.
4. Classifies every customer into a **CLV Tier**:

   | Segment | Rule (`total_spent`) | Meaning |
   | :--- | :--- | :--- |
   | **Platinum** | `> 1500` | Highest-value repeat customers |
   | **Gold** | `> 800` and `<= 1500` | Mid-to-high-value customers |
   | **Silver** | `<= 800` | Standard / entry-tier customers |

5. Prints the **Top 10 valuable customers** ordered by `total_spent DESC`.
6. Connects to `mongodb://localhost:27017/`, clears previous records in `ecommerce_db.customer_insights` (`delete_many({})`), and inserts the **Top 100** customer documents.

> **Graceful fallback:** If `pymongo` is not installed or MongoDB is unreachable, the script catches the error, prints a note (`Note on MongoDB export: ...`), and still completes the Spark summary table cleanly.

---

### Step 7: Verify the Serving Layer in MongoDB

Open `mongosh` and inspect the exported insights:

```bash
mongosh
```
>>>>>>> Stashed changes

```javascript
use ecommerce_db;

// Preview the top 5 customer insights
db.customer_insights.find().limit(5).pretty();

// Check total exported records (expected: 100)
db.customer_insights.countDocuments();

// Count customers per CLV segment within the top 100
db.customer_insights.aggregate([
  { $group: { _id: "$customer_segment", count: { $sum: 1 } } },
  { $sort: { count: -1 } }
]);
```

**Example document structure in `customer_insights`:**

```json
{
  "_id": "ObjectId(...)",
  "customer_id": "CUST823",
  "total_purchases": 12,
  "total_spent": 3420.75,
  "customer_segment": "Platinum"
}
```
*(Values above are illustrative; exact numbers depend on the generated dataset.)*

---

## Re-Running the Pipeline Safely

When running the pipeline a second time (especially after regenerating `ecommerce_orders.csv`):

```bash
# 1. Replace raw data in MongoDB (otherwise mongoimport appends duplicates)
mongosh ecommerce_db --eval "db.raw_orders.drop()"
mongoimport --db ecommerce_db --collection raw_orders --type csv --headerline --file ecommerce_orders.csv

# 2. Overwrite raw CSV in HDFS
hdfs dfs -put -f ecommerce_orders.csv /ecommerce/raw/

# 3. Remove previous Pig output directory (Pig fails if the destination already exists)
hdfs dfs -rm -r -f /ecommerce/cleaned/orders_clean

# 4. Re-run Pig, Hive, and Spark
pig -x mapreduce clean_data.pig
hive -f analytics.hql
spark-submit spark_processing.py
```

`spark_processing.py` automatically clears `ecommerce_db.customer_insights` before inserting new records.

---

## Troubleshooting

| Issue | Cause | Fix |
| :--- | :--- | :--- |
| `Pig: Output directory already exists` | `/ecommerce/cleaned/orders_clean` exists from a previous run. | Run `hdfs dfs -rm -r -f /ecommerce/cleaned/orders_clean` before re-running Pig. |
| `HDFS: Connection refused` | Hadoop NameNode/DataNode services are not running. | Start HDFS daemons and verify with `jps`. |
| `Note on MongoDB export: No module named 'pymongo'` | `pymongo` is not installed in Spark's Python environment. | Run `pip install pymongo` in the Python environment used by `spark-submit`. |
| `Note on MongoDB export: localhost:27017 ...` | MongoDB server is stopped or bound to another address. | Start the MongoDB service and confirm it listens on `mongodb://localhost:27017/`. |
| `Hive: clean_orders returns 0 rows` | Pig output has not been written to `/ecommerce/cleaned/orders_clean`. | Confirm Step 4 succeeded and check files with `hdfs dfs -ls /ecommerce/cleaned/orders_clean`. |
| `mongoimport: duplicate count (20000)` | `mongoimport` was run multiple times without dropping the collection. | Drop `raw_orders` first (`db.raw_orders.drop()`) before re-importing. |

---

## Future Enhancements

- Connect a BI or web dashboard (e.g., Streamlit, Power BI, Grafana, or React) to `ecommerce_db.customer_insights` for live visualization.
- Partition the Hive `clean_orders` table by `order_date` (year/month) and convert storage to **Parquet** or **ORC** for faster analytical queries.
- Expand `spark_processing.py` to export all customers (not only the top 100) and add **RFM (Recency, Frequency, Monetary)** scoring.
- Orchestrate the full pipeline on a schedule using **Apache Airflow** or a shell automation script.
- Add automated data-quality checks (row counts, null rates, and negative-amount assertions) between stages.

---

## License

This project is open for educational and demonstration use. Add a specific license file (e.g., MIT) before distributing publicly.
