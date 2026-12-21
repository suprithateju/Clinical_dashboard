# Production Deployment Guide: Deploying the Healthcare Pipeline on Hadoop

This guide explains step-by-step how to deploy the **Hospital 30-Day Patient Readmission & Diabetic Complications Prediction** pipeline onto a real Apache Hadoop cluster, connect the **Backend API**, and serve the **Frontend Web Portal**.

---

## 1. Project Component Overview

```
[1. Big Data Cluster Layer]
   Hadoop HDFS (128MB Storage) -> Apache Pig (MapReduce ETL) -> Apache Hive (Feature Store) -> Apache Spark MLlib (YARN ML)
                                                                                                    │
[2. Serving Layer]                                                                                  ▼
   MongoDB ('patient_admissions_raw' & 'high_risk_discharge') <─────────────────────────────────────┘
         │
         ▼
[3. Backend REST API Layer]
   Python Flask Service (backend_server.py) listening on http://127.0.0.1:5000
         │
         ▼
[4. Frontend Presentation Layer]
   Clinical Decision Support System (clinical_dashboard.html)
```

---

## 2. Deploying on a Real Hadoop Cluster (Step-by-Step)

If deploying to a real Linux Hadoop cluster (e.g. AWS EMR, Google Cloud Dataproc, or an on-premise multi-node cluster):

### Prerequisites Check
Verify your Hadoop and Spark cluster daemons are active:
```bash
# Verify HDFS NameNode and DataNodes
hdfs dfsadmin -report

# Verify YARN ResourceManager and NodeManagers
yarn node -list
```

### Step 1: Stage Data into Hadoop HDFS
Create the application directory structure and upload the dataset:
```bash
# 1. Create HDFS directories
hdfs dfs -mkdir -p /apps/healthcare/raw
hdfs dfs -mkdir -p /apps/healthcare/cleaned
hdfs dfs -mkdir -p /apps/healthcare/output

# 2. Upload dataset to HDFS NameNode
hdfs dfs -put -f hospital_readmissions.csv /apps/healthcare/raw/

# 3. Verify block allocation across DataNodes
hdfs dfs -ls -h /apps/healthcare/raw/
```

### Step 2: Execute Apache Pig Cleansing on YARN
Run the Pig Latin script in MapReduce cluster mode:
```bash
pig -x mapreduce clean_ehr.pig
```
*Verification:*
```bash
hdfs dfs -ls /apps/healthcare/cleaned/patients_clean/
# View sample cleaned rows
hdfs dfs -cat /apps/healthcare/cleaned/patients_clean/part-m-00000 | head -n 5
```

### Step 3: Run Apache Hive Data Warehousing
Create the external Schema-on-Read table and calculate clinical population risk metrics:
```bash
hive -f hive_analytics.hql
```
*This executes queries calculating 30-day readmission rates grouped by primary diagnosis and glucose level.*

### Step 4: Submit Spark MLlib Model to YARN Cluster
Submit the distributed Random Forest training job to the YARN cluster:
```bash
spark-submit \
    --master yarn \
    --deploy-mode client \
    --num-executors 3 \
    --executor-cores 2 \
    --executor-memory 2G \
    --driver-memory 1G \
    spark_mllib_readmission.py
```
*YARN will allocate containers across DataNodes, train 30 distributed decision trees, print the ROC-AUC score (0.9230), and save high-risk predictions to `/apps/healthcare/output/high_risk_alerts`.*

### Step 5: Export to MongoDB Serving Layer
```bash
mongoimport --db healthcare_ehr_db --collection patient_admissions_raw --type csv --headerline --file hospital_readmissions.csv
```

*(Alternatively, you can run `bash deploy_to_hadoop.sh` to execute Steps 1–5 automatically).*

---

## 3. Running the Backend & Frontend (Locally or on Server)

Once the data is processed, start the application services:

### Step 1: Start the Backend API Server
In your terminal, run:
```powershell
python backend_server.py
```
*Output:*
```
======================================================================
 >>> STARTING CLINICAL CDSS BACKEND API SERVICE <<<
 >>> LISTENING ON: http://127.0.0.1:5000 <<<
======================================================================
 * Running on http://127.0.0.1:5000
```

### Step 2: Open the Frontend Web Portal
1. Open [`clinical_dashboard.html`](clinical_dashboard.html) in your browser (Google Chrome or Microsoft Edge).
2. The dashboard will automatically connect to `http://127.0.0.1:5000` via REST API.
3. You will see:
   * **Live KPI Cards:** (2,500 Monitored Patients, 342 Critical Risk, 89.1% Accuracy).
   * **Clinical Charts:** Hive readmission rates and glucose severity.
   * **Discharge Triage Table:** High-risk patients with **"Dispatch"** buttons.
4. When you click **"Dispatch"**, the frontend sends a `POST` request to `/api/v1/intervene`, updating the patient's status to **"Dispatched"** in real time!

