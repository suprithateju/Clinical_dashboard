-- ==============================================================================
-- clean_ehr.pig: Apache Pig ETL Script for Patient EHR Data Sanitation
-- Submits as MapReduce Job to YARN ResourceManager on Hadoop Cluster
-- ==============================================================================

-- 1. Load raw patient data from Hadoop HDFS
raw_patients = LOAD '/apps/healthcare/raw/hospital_readmissions.csv' USING PigStorage(',')
    AS (
        patient_id:chararray,
        age_group:chararray,
        primary_diagnosis:chararray,
        admission_type:chararray,
        hospital_stay_days:int,
        num_medications:int,
        num_lab_procedures:int,
        glucose_level:chararray,
        readmitted_30_days:int
    );

-- 2. Filter out CSV header row
no_header = FILTER raw_patients BY patient_id != 'patient_id';

-- 3. Clinical Data Cleansing: Remove records with corrupted negative stays or zero medications
clean_records = FILTER no_header BY 
    hospital_stay_days > 0 AND 
    num_medications > 0 AND 
    patient_id IS NOT NULL;

-- 4. Store cleansed output back into HDFS as TSV format for Hive & Spark
STORE clean_records INTO '/apps/healthcare/cleaned/patients_clean' USING PigStorage('\t');

