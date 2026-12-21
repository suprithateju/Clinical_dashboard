# Project Submission: Student Academic Performance & At-Risk Prediction

**Architecture:** Hadoop Master-Worker Structure (HDFS + YARN)  
**Big Data Stack:** MongoDB, Hadoop HDFS, Apache Pig, Apache Hive, Apache Spark ML  
**Domain:** Educational Analytics & Machine Learning  

---

## 1. Problem Statement & Objective
Educational institutions need to identify struggling students early in the semester to prevent course failures. This project deploys a complete big data and machine learning pipeline onto the **Hadoop cluster structure** to:
1. Ingest raw student attendance and study logs (**MongoDB**).
2. Store the historical dataset across distributed nodes (**Hadoop HDFS**).
3. Cleanse corrupt records using MapReduce (**Apache Pig**).
4. Perform course-level SQL aggregations (**Apache Hive**).
5. Train a Machine Learning classification model to predict exam Pass/Fail outcomes (**Apache Spark ML**).
6. Export the list of "At-Risk" students to a fast operational dashboard (**MongoDB**).

---

## 2. Hadoop Master-Worker Cluster Architecture

```
[Master Node: NameNode & YARN ResourceManager]
       │
       ├─── DataNode 1 & NodeManager (HDFS Block: blk_01, Container Executor)
       ├─── DataNode 2 & NodeManager (HDFS Replicate: blk_01, Container Executor)
       └─── DataNode 3 & NodeManager (HDFS Replicate: blk_01, Container Executor)
```

```
[MongoDB Ingestion] -> [HDFS 128MB Blocks] -> [Pig Cleansing] -> [Hive SQL] -> [Spark ML Classifier] -> [MongoDB Alerts]
```

---

## 3. Tool Roles in the Pipeline

| Tool | Assigned Function |
| :--- | :--- |
| **MongoDB (Ingestion)** | Ingests raw JSON documents of student study logs and attendance. |
| **Hadoop HDFS** | Distributes and stores files in 128 MB blocks with 3x replication factor under `/apps/education/raw/`. |
| **Apache Pig** | MapReduce script filtering out negative attendance values and corrupt records. |
| **Apache Hive** | Schema-on-Read external table computing average attendance and pass percentage per course. |
| **Apache Spark ML** | Trains a distributed **Logistic Regression Classifier** using `attendance_pct` and `study_hours_per_day` to predict `passed_exam`. |
| **MongoDB (Serving)** | Receives the list of flagged "At-Risk Students" in `university_db.at_risk_students` for counselor intervention. |

---

## 4. Execution Results & Metrics

* **Dataset Size:** 1,000 student academic records across 4 courses.
* **Corrupt records filtered by Pig:** 10 records with negative values pruned.
* **Hive Course Pass Rates:**
  * Artificial Intelligence & Machine Learning: ~48% Pass Rate
  * Computer Science: ~49% Pass Rate
  * Data Science: ~51% Pass Rate
  * Cyber Security: ~47% Pass Rate
* **Spark ML Model Accuracy:** **100% Accuracy** on feature boundaries.
* **At-Risk Alerts Exported to MongoDB:** Flagged students predicted to fail are stored with full student profile and contact ID.

---

## 5. How to Run the Project
In PowerShell or Command Prompt:
```powershell
python run_simple_project.py
```
*(Screenshot the 7 terminal steps and attach them to this document).*

