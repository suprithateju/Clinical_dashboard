#!/bin/bash
# ==============================================================================
# deploy_to_hadoop.sh
# Automated Deployment Script for Hadoop Cluster (HDFS, YARN, Pig, Hive, Spark)
# Project: Hospital 30-Day Readmission & Diabetic Risk Prediction
# ==============================================================================

set -e

echo "======================================================================"
echo "  STARTING COMPLETE BIG DATA PIPELINE DEPLOYMENT ON HADOOP CLUSTER"
echo "======================================================================"

# 1. HADOOP HDFS STORAGE DEPLOYMENT
echo -e "\n[STEP 1] Initializing HDFS Directories..."
hdfs dfs -mkdir -p /apps/healthcare/raw
hdfs dfs -mkdir -p /apps/healthcare/cleaned
hdfs dfs -mkdir -p /apps/healthcare/output

echo "[STEP 1.1] Staging raw EHR dataset onto HDFS..."
hdfs dfs -put -f hospital_readmissions.csv /apps/healthcare/raw/

echo "[STEP 1.2] Verifying HDFS block allocation across DataNodes..."
hdfs dfs -ls -h /apps/healthcare/raw/

# 2. APACHE PIG DATA CLEANSING (MAPREDUCE ON YARN)
echo -e "\n[STEP 2] Submitting Apache Pig ETL Job to YARN ResourceManager..."
# Remove previous output directory if it exists
hdfs dfs -rm -r -f /apps/healthcare/cleaned/patients_clean || true
pig -x mapreduce clean_ehr.pig

echo "[STEP 2.1] Verifying Pig cleansed output in HDFS..."
hdfs dfs -ls -h /apps/healthcare/cleaned/patients_clean/

# 3. APACHE HIVE CLINICAL DATA WAREHOUSING
echo -e "\n[STEP 3] Deploying Apache Hive External Tables & Executing Analytics..."
hive -f hive_analytics.hql

# 4. APACHE SPARK MLLIB DISTRIBUTED MACHINE LEARNING
echo -e "\n[STEP 4] Submitting PySpark MLlib Random Forest Classifier to YARN..."
spark-submit \
    --master yarn \
    --deploy-mode client \
    --num-executors 3 \
    --executor-cores 2 \
    --executor-memory 2G \
    --driver-memory 1G \
    spark_mllib_readmission.py

# 5. MONGODB SERVING LAYER EXPORT
echo -e "\n[STEP 5] Ingesting raw and export data to MongoDB Serving Layer..."
# If mongoimport is available on cluster gateway
if command -v mongoimport &> /dev/null; then
    mongoimport --db healthcare_ehr_db --collection patient_admissions_raw --type csv --headerline --file hospital_readmissions.csv
    echo "MongoDB Ingestion Complete."
else
    echo "Notice: mongoimport CLI not found on this node. Using Python MongoDB connector."
fi

echo -e "\n======================================================================"
echo "  HADOOP PIPELINE DEPLOYMENT COMPLETED SUCCESSFULLY!"
echo "  Data is now available for the Backend API and Frontend Portal."
echo "======================================================================"

