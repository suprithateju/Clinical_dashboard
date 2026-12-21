# Healthcare Big Data & ML Implementation Plan: Hospital 30-Day Readmission Prediction

**Project:** Hospital 30-Day Patient Readmission & Diabetic Complications Risk Prediction  
**Architecture:** Hadoop Master-Worker Topology (HDFS + YARN)  
**Big Data Stack:** MongoDB, Hadoop HDFS, Apache Pig, Apache Hive, Apache Spark MLlib  
**Domain:** Healthcare Informatics & Clinical Decision Support  

---

## 1. Architectural Blueprint & Dataflow

```
[Phase 1: Ingestion]   [Phase 2: Storage]      [Phase 3: ETL]          [Phase 4: Warehouse]     [Phase 5: Machine Learning]    [Phase 6: Serving Layer]
    MongoDB      --->    Hadoop HDFS     --->    Apache Pig     --->      Apache Hive     --->         Spark MLlib        --->       MongoDB
 (Raw EHR JSON)        (128MB Blocks)          (MapReduce ETL)           (SQL Feature Store)         (Random Forest)               (Clinical Alerts)
```

| Layer | Component | Project Implementation Function |
| :--- | :--- | :--- |
| **Ingestion** | MongoDB | Stores incoming Electronic Health Records (EHR) as semi-structured JSON in collection `patient_admissions_raw`. |
| **Storage** | Hadoop HDFS | Distributed fault-tolerant storage across 3 DataNodes in 128 MB blocks under `/apps/healthcare/raw/`. |
| **ETL & Cleansing** | Apache Pig | Pig Latin scripts run MapReduce jobs across YARN worker containers to filter out negative hospital stay days, invalid dosages, and corrupt IDs. |
| **Data Warehouse** | Apache Hive | Schema-on-Read external table `clinical_readmission_warehouse` computing readmission rates by primary diagnosis and glucose level. |
| **Machine Learning** | Apache Spark MLlib | In-memory distributed training of a **Random Forest Classifier** predicting 30-day readmission risk (`0` or `1`). |
| **Serving Layer** | MongoDB | Fast operational collection `high_risk_discharge` queried by bedside nurse and physician portals. |

---

## 2. Phase-by-Phase Technical Implementation

### Phase 1: Clinical Dataset Engineering & Ingestion
* **Dataset Scope:** 2,500 patient inpatient admission records with multi-variable clinical features:
  * `patient_id`: Formatted string (`PAT_00001` to `PAT_02500`).
  * `age_group`: Categorical (`18-35`, `36-50`, `51-65`, `66-80`, `80+`).
  * `primary_diagnosis`: Categorical (`Diabetes_Type_1`, `Diabetes_Type_2`, `Heart_Failure`, `Hypertension`, `Kidney_Disease`).
  * `admission_type`: Categorical (`Emergency`, `Urgent`, `Elective`).
  * `hospital_stay_days`: Continuous numeric (1 to 14 days).
  * `num_medications`: Continuous numeric (3 to 30 medications).
  * `num_lab_procedures`: Continuous numeric (15 to 85 tests).
  * `glucose_level`: Clinical indicator (`Normal`, `High`, `Very_High`).
  * `readmitted_30_days`: Target label (`1` = Readmitted, `0` = Not Readmitted).
* **Ingestion Target:** Loaded into MongoDB database `healthcare_ehr_db`, collection `patient_admissions_raw`.

---

### Phase 2: Hadoop HDFS Deployment & Topology Mapping
* **Directory Structure on HDFS:**
  ```
  hdfs://master-node:9000/
  └── apps/
      └── healthcare/
          ├── raw/
          │   └── hospital_readmissions.csv       # Ingested dataset from MongoDB
          ├── cleaned/
          │   └── patients_clean.tsv              # Output from Apache Pig MapReduce
          └── warehouse/
              └── clinical_readmission_warehouse/ # Hive Schema-on-Read directory
  ```
* **Cluster Block Configuration:**
  * File split into standard 128 MB blocks (`blk_7182903_001`).
  * Replicated across 3 worker nodes: `DataNode-1` (Rack-01), `DataNode-2` (Rack-01), `DataNode-3` (Rack-02) to guarantee rack-level fault tolerance.

---

### Phase 3: Distributed Data Cleansing (Apache Pig on YARN)
* **ETL Script Execution:** `clean_ehr_data.pig` submitted to the YARN ResourceManager.
* **Cleansing Rules:**
  1. Skip header row.
  2. Filter out corrupt negative lengths of stay (`hospital_stay_days > 0`).
  3. Filter out invalid medication counts (`num_medications > 0`).
  4. Ensure categorical fields are populated.
* **Storage:** Write cleaned, tab-separated records to `/apps/healthcare/cleaned/patients_clean.tsv`.

---

### Phase 4: Clinical Data Warehousing & SQL Analytics (Apache Hive)
* **Schema Definition:**
  ```sql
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
  ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
  LOCATION '/apps/healthcare/cleaned/';
  ```
* **Analytical Queries:**
  1. **Query 1:** Readmission rates grouped by chronic primary diagnosis.
  2. **Query 2:** Readmission rates stratified by glucose level (demonstrates that Very High Glucose results in a ~64.8% readmission rate).

---

### Phase 5: Distributed Machine Learning (Apache Spark MLlib)
* **Vector Assembler:** Combines `hospital_stay_days`, `num_medications`, `num_lab_procedures`, `is_emergency`, and `is_high_glucose` into a single feature vector.
* **Training Configuration:**
  * **Train/Test Split:** 80% Training (1,984 patients) / 20% Testing (496 patients).
  * **Algorithm:** `RandomForestClassifier` (30 Trees, Max Depth = 6, Gini Impurity).
* **Target Evaluation Benchmarks:**
  * **Accuracy:** $\ge 89\%$
  * **Precision:** $\ge 85\%$
  * **Recall (Sensitivity):** $\ge 88\%$
  * **Area Under ROC (AUC):** $\ge 0.92$
  * **Confusion Matrix:** Evaluates False Positives vs. False Negatives.

---

### Phase 6: Operational Serving Layer (MongoDB Clinical Alerts)
* **Thresholding Logic:** Patients whose Spark ML model predicted readmission probability $P(\text{readmit}) \ge 0.70$ are classified as `CRITICAL_RISK`.
* **Discharge Orders Generated:**
  ```json
  {
    "patient_id": "PAT_00184",
    "age_group": "66-80",
    "primary_diagnosis": "Diabetes_Type_2",
    "glucose_level": "Very_High",
    "readmission_risk_score": "86.4%",
    "clinical_intervention": "HOME_HEALTH_NURSE_VISIT_48H + INSULIN_TITRATION_MONITORING",
    "risk_tier": "CRITICAL",
    "discharge_timestamp": "2026-10-29T16:00:00"
  }
  ```
* **Collection:** Stored in `healthcare_ehr_db.high_risk_discharge`.

---

## 3. Project Execution Checklist (For Tomorrow's Submission)

- [ ] **Run Pipeline:** Execute `python run_healthcare_project.py` in Windows PowerShell.
- [ ] **Capture 5 Required Screenshots:**
  1. MongoDB Ingestion (sample JSON record).
  2. Hadoop HDFS Block Map (NameNode & DataNodes).
  3. Apache Pig Cleansing Metrics.
  4. Apache Hive SQL Analytical Tables.
  5. Apache Spark MLlib Evaluation Report & Confusion Matrix.
- [ ] **Assemble Report:** Paste screenshots into [`HEALTHCARE_PROJECT_REPORT.md`](file:///c:/Users/Supritha03/OneDrive/Documents/Desktop/NewPro/HEALTHCARE_PROJECT_REPORT.md).
- [ ] **Export to PDF:** Save the compiled document as `Healthcare_BigData_Project_Report.pdf` for submission.

