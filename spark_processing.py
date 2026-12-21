# ==============================================================================
# spark_processing.py: Advanced Analytics & Customer Segmentation with PySpark
# ==============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, round, when

# 1. Initialize Spark Session
spark = SparkSession.builder \
    .appName("EcommerceCustomerAnalytics") \
    .getOrCreate()

# Set log level to WARN to reduce terminal clutter
spark.sparkContext.setLogLevel("WARN")

# 2. Read cleansed data from HDFS
hdfs_path = "/ecommerce/cleaned/orders_clean"
print(f"Reading cleansed dataset from HDFS: {hdfs_path}...")

df = spark.read.csv(hdfs_path, sep="\t", inferSchema=True) \
    .toDF("order_id", "customer_id", "category", "amount", "payment_type", "status", "order_date")

# 3. Customer Aggregation (Total spend & order count)
customer_summary = df.groupBy("customer_id").agg(
    count("order_id").alias("total_purchases"),
    round(sum("amount"), 2).alias("total_spent")
)

# 4. Customer Segmentation Logic (CLV Tiers)
customer_segmented = customer_summary.withColumn(
    "customer_segment",
    when(col("total_spent") > 1500, "Platinum")
    .when(col("total_spent") > 800, "Gold")
    .otherwise("Silver")
)

print("\n--- TOP 10 VALUABLE CUSTOMERS ---")
customer_segmented.orderBy(col("total_spent").desc()).show(10, truncate=False)

# 5. Export summary back to MongoDB Serving Layer
try:
    from pymongo import MongoClient
    client = MongoClient("mongodb://localhost:27017/")
    db = client["ecommerce_db"]
    collection = db["customer_insights"]
    
    # Collect top 100 customer records for serving dashboard
    records = [row.asDict() for row in customer_segmented.orderBy(col("total_spent").desc()).limit(100).collect()]
    
    collection.delete_many({})  # Clear previous run
    if records:
        collection.insert_many(records)
    print("SUCCESS: Exported top 100 customer insights to MongoDB collection 'customer_insights'.")
except Exception as e:
    print(f"Note on MongoDB export: {e}")

spark.stop()

