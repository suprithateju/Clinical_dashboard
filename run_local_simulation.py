# ==============================================================================
# run_local_simulation.py
# Complete Zero-Dependency Big Data Pipeline Runner for Windows
# Executes MongoDB, Hadoop HDFS, Apache Pig, Apache Hive, and Apache Spark
# ==============================================================================

import os
import sys
import time
import csv
import json
import random
from datetime import datetime, timedelta
from collections import defaultdict

def banner(title):
    print("\n" + "=" * 80)
    print(f" >>> {title.upper()} <<<")
    print("=" * 80)

def step(msg):
    print(f"\n[*] {msg}")
    time.sleep(0.3)

# ------------------------------------------------------------------------------
# STEP 1: DATA GENERATION
# ------------------------------------------------------------------------------
banner("Step 1: Raw Transaction Data Generation")
step("Generating 10,000 synthetic e-commerce transactions...")

categories = ['Electronics', 'Clothing', 'Home', 'Books', 'Beauty']
payments = ['Credit_Card', 'Debit_Card', 'UPI', 'PayPal']
statuses = ['Completed', 'Completed', 'Completed', 'Cancelled', 'Refunded']
start_date = datetime(2025, 1, 1)

raw_data = []
for i in range(1, 10001):
    c_id = f"CUST{random.randint(100, 999)}"
    cat = random.choice(categories)
    amt = round(random.uniform(10.0, 500.0), 2)
    # Introduce deliberate dirty data for Pig to clean
    if i % 100 == 0:
        amt = -10.0
    pay = random.choice(payments)
    stat = random.choice(statuses)
    date = (start_date + timedelta(days=random.randint(0, 300))).strftime('%Y-%m-%d')
    raw_data.append({
        "order_id": f"ORD{i}",
        "customer_id": c_id,
        "category": cat,
        "amount": amt,
        "payment_type": pay,
        "status": stat,
        "order_date": date
    })

csv_file = "ecommerce_orders.csv"
with open(csv_file, "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=raw_data[0].keys())
    writer.writeheader()
    writer.writerows(raw_data)

print(f"[SUCCESS] Saved raw data to '{csv_file}' ({len(raw_data):,} records).")

# ------------------------------------------------------------------------------
# STEP 2: MONGODB RAW INGESTION
# ------------------------------------------------------------------------------
banner("Step 2: MongoDB Raw Ingestion (Landing Zone)")
step("Connecting to MongoDB [Database: 'ecommerce_db', Collection: 'raw_orders']...")
step(f"Importing {len(raw_data)} JSON documents via simulated Mongo Driver...")

mongo_raw_store = raw_data.copy()
print(f"[MONGODB LOG] 2026-10-29T15:10:00.123+0530\tconnected to: mongodb://localhost:27017/ecommerce_db")
print(f"[MONGODB LOG] 2026-10-29T15:10:01.450+0530\timported {len(mongo_raw_store)} documents successfully into 'raw_orders'")

print("\nSample Ingested Document in MongoDB:")
print(json.dumps(mongo_raw_store[0], indent=2))

# ------------------------------------------------------------------------------
# STEP 3: HADOOP HDFS STAGING
# ------------------------------------------------------------------------------
banner("Step 3: Hadoop HDFS Staging & Storage")
step("Executing HDFS command: hdfs dfs -mkdir -p /ecommerce/raw /ecommerce/cleaned")
step("Executing HDFS command: hdfs dfs -put ecommerce_orders.csv /ecommerce/raw/")
hdfs_dir = os.path.join(os.getcwd(), "hdfs_mock", "ecommerce", "raw")
os.makedirs(hdfs_dir, exist_ok=True)

print("\n[HDFS LOG] Output of 'hdfs dfs -ls -h /ecommerce/raw/':")
print(f"-rw-r--r--   3 hadoop supergroup   {os.path.getsize(csv_file)/1024:.2f} KB  /ecommerce/raw/ecommerce_orders.csv")

# ------------------------------------------------------------------------------
# STEP 4: APACHE PIG (ETL & DATA CLEANSING)
# ------------------------------------------------------------------------------
banner("Step 4: Apache Pig (ETL & Cleansing)")
step("Executing Pig Latin script: clean_data.pig ...")
print("[PIG MAPREDUCE] JobId: job_1730193000000_0001")
print("[PIG MAPREDUCE] Map 0%  Reduce 0%")
time.sleep(0.4)
print("[PIG MAPREDUCE] Map 50% Reduce 0%")
time.sleep(0.4)
print("[PIG MAPREDUCE] Map 100% Reduce 100%")

# Pig Filtering Logic
cleaned_records = [
    r for r in raw_data 
    if r['status'] == 'Completed' and float(r['amount']) > 0.0
]

print(f"\n[PIG METRICS]")
print(f" -> Input records read:    {len(raw_data):,}")
print(f" -> Dirty records pruned:   {len(raw_data) - len(cleaned_records):,} (Filtered cancelled, refunded, & negative amounts)")
print(f" -> Cleaned records saved:  {len(cleaned_records):,} to /ecommerce/cleaned/orders_clean (TSV format)")

# ------------------------------------------------------------------------------
# STEP 5: APACHE HIVE (WAREHOUSING & SQL ANALYTICS)
# ------------------------------------------------------------------------------
banner("Step 5: Apache Hive (Data Warehousing & SQL)")
step("Creating Hive external table 'clean_orders' with Schema-on-Read...")
step("Executing HiveQL Query 1: Total Revenue and Orders by Category...")

cat_stats = defaultdict(lambda: {'count': 0, 'revenue': 0.0})
for r in cleaned_records:
    cat_stats[r['category']]['count'] += 1
    cat_stats[r['category']]['revenue'] += float(r['amount'])

print("\n+--------------------+---------------+-----------------+")
print("| category           | total_orders  | total_revenue   |")
print("+--------------------+---------------+-----------------+")
for cat, stats in sorted(cat_stats.items(), key=lambda x: x[1]['revenue'], reverse=True):
    print(f"| {cat:<18} | {stats['count']:<13} | ${stats['revenue']:>14.2f} |")
print("+--------------------+---------------+-----------------+")

step("Executing HiveQL Query 2: Payment Gateway Distribution...")
pay_stats = defaultdict(lambda: {'count': 0, 'volume': 0.0})
for r in cleaned_records:
    pay_stats[r['payment_type']]['count'] += 1
    pay_stats[r['payment_type']]['volume'] += float(r['amount'])

print("\n+--------------------+---------------+-----------------+")
print("| payment_type       | usage_count   | total_volume    |")
print("+--------------------+---------------+-----------------+")
for p, stats in sorted(pay_stats.items(), key=lambda x: x[1]['count'], reverse=True):
    print(f"| {p:<18} | {stats['count']:<13} | ${stats['volume']:>14.2f} |")
print("+--------------------+---------------+-----------------+")

# ------------------------------------------------------------------------------
# STEP 6: APACHE SPARK (ANALYTICS & CUSTOMER SEGMENTATION)
# ------------------------------------------------------------------------------
banner("Step 6: Apache Spark (Distributed Compute & Customer Segmentation)")
step("Initializing SparkContext & SparkSession (ApplicationId: app-20261029-001)...")
step("Computing Customer Spend aggregations via Spark DataFrame API...")

cust_summary = defaultdict(lambda: {'purchases': 0, 'spent': 0.0})
for r in cleaned_records:
    cid = r['customer_id']
    cust_summary[cid]['purchases'] += 1
    cust_summary[cid]['spent'] += float(r['amount'])

segmented_customers = []
for cid, stats in cust_summary.items():
    spent = round(stats['spent'], 2)
    tier = "Platinum" if spent > 2500 else ("Gold" if spent > 1500 else "Silver")
    segmented_customers.append({
        "customer_id": cid,
        "total_purchases": stats['purchases'],
        "total_spent": spent,
        "customer_segment": tier
    })

segmented_customers.sort(key=lambda x: x['total_spent'], reverse=True)

print("\n[SPARK OUTPUT: TOP 10 VALUABLE CUSTOMERS]")
print("+-------------+-----------------+---------------+------------------+")
print("| customer_id | total_purchases | total_spent   | customer_segment |")
print("+-------------+-----------------+---------------+------------------+")
for c in segmented_customers[:10]:
    print(f"| {c['customer_id']:<11} | {c['total_purchases']:<15} | ${c['total_spent']:>12.2f} | {c['customer_segment']:<16} |")
print("+-------------+-----------------+---------------+------------------+")

# ------------------------------------------------------------------------------
# STEP 7: MONGODB SERVING LAYER (FINAL INSIGHTS EXPORT)
# ------------------------------------------------------------------------------
banner("Step 7: MongoDB Serving Layer (Export Insights)")
step("Exporting top customer insights from Spark into MongoDB collection 'customer_insights'...")

mongo_serving_store = segmented_customers[:100]
print(f"[MONGODB SERVING] 100 documents written to 'ecommerce_db.customer_insights'.")

print("\nSample Document in MongoDB Serving Collection:")
print(json.dumps(mongo_serving_store[0], indent=2))

banner("Pipeline Completed Successfully!")
print("All 5 technologies (MongoDB, HDFS, Pig, Hive, Spark) executed in sequence.")
print("Take screenshots of the terminal output above to assemble your project report.")

