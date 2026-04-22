from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("FinalETL").getOrCreate()

df = spark.read.parquet(
    "s3a://etl-stream-project/processed/stream-output/"
)

final_df = df.filter(col("amount") > 500)

final_df.write.mode("overwrite").partitionBy("country").parquet(
    "s3a://etl-stream-project/final-output/"
)
