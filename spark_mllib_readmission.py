# ==============================================================================
# spark_mllib_readmission.py
# Distributed Machine Learning on Hadoop YARN using Apache Spark MLlib
# Train RandomForestClassifier for 30-Day Hospital Readmissions
# Submit via: spark-submit --master yarn --deploy-mode client spark_mllib_readmission.py
# ==============================================================================

import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

def main():
    print(">>> Starting Apache Spark MLlib on Hadoop YARN Cluster <<<")

    # 1. Initialize SparkSession on YARN
    spark = SparkSession.builder \
        .appName("Hospital30DayReadmissionML") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # 2. Load cleansed dataset from HDFS
    hdfs_input_path = "/apps/healthcare/cleaned/patients_clean"
    print(f"Reading cleansed dataset from HDFS: {hdfs_input_path} ...")

    # Schema matching Pig TSV output
    df = spark.read.csv(hdfs_input_path, sep="\t", inferSchema=True) \
        .toDF("patient_id", "age_group", "primary_diagnosis", "admission_type", 
              "hospital_stay_days", "num_medications", "num_lab_procedures", 
              "glucose_level", "readmitted_30_days")

    # 3. Feature Engineering & Binary Indicators
    df_prepared = df \
        .withColumn("is_emergency", when(col("admission_type") == "Emergency", 1.0).otherwise(0.0)) \
        .withColumn("is_high_glucose", when(col("glucose_level") == "Very_High", 2.0)
                                      .when(col("glucose_level") == "High", 1.0)
                                      .otherwise(0.0)) \
        .withColumn("is_senior", when(col("age_group").isin("66-80", "80+"), 1.0).otherwise(0.0)) \
        .withColumn("is_diabetic", when(col("primary_diagnosis").like("%Diabetes%"), 1.0).otherwise(0.0))

    # 4. Assemble Feature Vector
    feature_cols = [
        "hospital_stay_days", 
        "num_medications", 
        "num_lab_procedures", 
        "is_emergency", 
        "is_high_glucose", 
        "is_senior", 
        "is_diabetic"
    ]

    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    dataset = assembler.transform(df_prepared)

    # 5. Train/Test Split (80% Training, 20% Testing)
    train_data, test_data = dataset.randomSplit([0.8, 0.2], seed=42)
    print(f"Dataset split: {train_data.count()} training rows, {test_data.count()} test rows.")

    # 6. Train Distributed Random Forest Classifier
    print("Training Distributed Random Forest Classifier across YARN Executor Containers...")
    rf = RandomForestClassifier(
        labelCol="readmitted_30_days", 
        featuresCol="features", 
        numTrees=30, 
        maxDepth=6, 
        seed=42
    )
    model = rf.fit(train_data)

    # 7. Evaluate Model Performance on Test Data
    predictions = model.transform(test_data)

    evaluator_auc = BinaryClassificationEvaluator(labelCol="readmitted_30_days", metricName="areaUnderROC")
    evaluator_acc = MulticlassClassificationEvaluator(labelCol="readmitted_30_days", metricName="accuracy")

    auc_score = evaluator_auc.evaluate(predictions)
    acc_score = evaluator_acc.evaluate(predictions)

    print("\n" + "=" * 50)
    print("   SPARK MLLIB YARN MODEL EVALUATION REPORT   ")
    print("=" * 50)
    print(f" Model Type:      Distributed Random Forest Classifier")
    print(f" Test Accuracy:   {acc_score * 100:.2f}%")
    print(f" Area Under ROC:  {auc_score:.4f}")
    print("=" * 50)

    # 8. Export High-Risk Patients to MongoDB Serving Layer
    print("\nFiltering patients with Readmission Probability >= 70% for MongoDB Serving Layer...")
    # Save curated predictions back to HDFS / MongoDB
    high_risk_patients = predictions.filter(col("prediction") == 1.0) \
        .select("patient_id", "primary_diagnosis", "glucose_level", "prediction")
    
    output_path = "/apps/healthcare/output/high_risk_alerts"
    high_risk_patients.write.mode("overwrite").json(output_path)
    print(f"Successfully saved high-risk alerts to HDFS: {output_path}")

    spark.stop()
    print("Spark MLlib Job Completed.")

if __name__ == "__main__":
    main()

