-- ==============================================================================
-- hive_analytics.hql: Apache Hive Data Warehousing & Clinical Population Queries
-- Executes on Hadoop Cluster against Pig-cleansed HDFS dataset
-- ==============================================================================

CREATE DATABASE IF NOT EXISTS healthcare_analytics;
USE healthcare_analytics;

-- 1. Create External Schema-on-Read Table pointing to cleansed HDFS directory
CREATE EXTERNAL TABLE IF NOT EXISTS clinical_readmission_warehouse (
    patient_id STRING,
    age_group STRING,
    primary_diagnosis STRING,
    admission_type STRING,
    hospital_stay_days INT,
    num_medications INT,
    num_lab_procedures INT,
    glucose_level STRING,
    readmitted_30_days INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
LOCATION '/apps/healthcare/cleaned/patients_clean';

-- 2. Query 1: 30-Day Readmission Rate by Primary Diagnosis
SELECT 
    primary_diagnosis,
    COUNT(patient_id) AS total_patients,
    SUM(readmitted_30_days) AS total_readmitted,
    ROUND((SUM(readmitted_30_days) / COUNT(patient_id)) * 100, 2) AS readmission_rate_pct
FROM clinical_readmission_warehouse
GROUP BY primary_diagnosis
ORDER BY readmission_rate_pct DESC;

-- 3. Query 2: Impact of Glucose Test Results on Readmission Risk
SELECT 
    glucose_level,
    COUNT(patient_id) AS total_patients,
    SUM(readmitted_30_days) AS total_readmitted,
    ROUND((SUM(readmitted_30_days) / COUNT(patient_id)) * 100, 2) AS readmission_rate_pct
FROM clinical_readmission_warehouse
GROUP BY glucose_level
ORDER BY readmission_rate_pct DESC;

