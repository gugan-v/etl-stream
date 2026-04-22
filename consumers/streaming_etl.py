from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("StreamingETL") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.InstanceProfileCredentialsProvider") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("customer_id", IntegerType()),
    StructField("order_id", IntegerType()),
    StructField("amount", IntegerType()),
    StructField("order_status", StringType()),
    StructField("country", StringType()),
    StructField("city", StringType()),
    StructField("timestamp", StringType())
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders_topic") \
    .option("failOnDataLoss", "false") \
    .load()

json_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

filtered_df = json_df.filter(
    (col("amount") > 200) &
    (col("order_status") == "success")
)

query = filtered_df.writeStream \
    .format("parquet") \
    .option("path", "s3a://etl-stream-project/processed/stream-output/") \
    .option("checkpointLocation", "s3a://etl-stream-project/checkpoints/stream/") \
    .partitionBy("country") \
    .start()

query.awaitTermination()
