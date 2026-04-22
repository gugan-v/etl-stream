from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from configs.aws_config import RAW_PATH, PROCESSED_PATH
from configs.spark_config import APP_NAME, SPARK_CONFIG


def create_spark_session():
    builder = SparkSession.builder.appName(APP_NAME)

    for key, value in SPARK_CONFIG.items():
        builder = builder.config(key, value)

    return builder.getOrCreate()


def run_batch_etl():
    spark = create_spark_session()

    print("🚀 Starting Batch ETL Job...")

    # Read raw data from S3
    df = spark.read.option("header", True).csv(RAW_PATH)

    print("✅ Data read from S3")

    # Simple transformations
    df_clean = df.dropna()

    # Example transformation (change column name if needed)
    if "age" in df_clean.columns:
        df_clean = df_clean.filter(col("age") > 18)

    print("✅ Data transformed")

    # Write processed data to S3
    df_clean.write.mode("overwrite").parquet(PROCESSED_PATH)

    print("✅ Data written to S3")

    spark.stop()
    print("🎉 Batch ETL Completed Successfully")


if __name__ == "__main__":
    run_batch_etl()
