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

A clinical decision support prototype for 30-day hospital readmission risk. It pairs a Flask-served web dashboard with a Hadoop pipeline (Pig, Hive, Spark MLlib) over 2,500 synthetic patient records.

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
```

The dashboard reads the local CSV and is not yet connected to the Spark output.

## Tech Stack

| Layer | Technology |
|---|---|
| Frontend | HTML, JavaScript, Tailwind CSS, Chart.js, Font Awesome |
| Backend | Python, Flask |
| Storage | Hadoop HDFS, MongoDB (raw ingestion) |
| Processing | Apache Pig, Apache Hive, YARN |
| Machine Learning | Apache Spark MLlib (PySpark) |

## Installation

```bash
git clone https://github.com/suprithateju/Clinical_dashboard.git
cd Clinical_dashboard
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install flask
```

## Usage

### Run the dashboard

```bash
python backend_server.py
```

Open `http://127.0.0.1:5000/`. An internet connection is needed for CDN assets.

### Run the local simulation

```bash
python run_healthcare_project.py
```

This regenerates `hospital_readmissions.csv` and prints simulated pipeline stages.

### Deploy to a Hadoop cluster

Requires configured HDFS, YARN, Pig, Hive and Spark (with NumPy for PySpark ML). `mongoimport` is optional.

```bash
chmod +x deploy_to_hadoop.sh
./deploy_to_hadoop.sh
```

## API Reference

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/v1/status` | Service and cluster status |
| GET | `/api/v1/kpi` | Summary metrics |
| GET | `/api/v1/analytics/diagnosis` | Readmission rate by diagnosis |
| GET | `/api/v1/analytics/glucose` | Readmission rate by glucose level |
| GET | `/api/v1/patients` | First 30 patients with risk tiers |
| POST | `/api/v1/intervene` | Dispatch an intervention (stored in memory) |

```bash
curl -X POST http://127.0.0.1:5000/api/v1/intervene \
  -H "Content-Type: application/json" \
  -d '{"patient_id": "PAT_00001"}'
```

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

The repository also contains separate e-commerce, churn, fraud and Uber analytics exercises.

