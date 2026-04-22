from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("StreamingETL") \
    .getOrCreate()

spark._jsc.hadoopConfiguration().set(
    "fs.s3a.aws.credentials.provider",
    "com.amazonaws.auth.InstanceProfileCredentialsProvider"
)

schema = StructType([
    StructField("customer_id", IntegerType()),
    StructField("order_id", IntegerType()),
    StructField("amount", IntegerType()),
    StructField("order_status", StringType()),
    StructField("country", StringType()),
    StructField("city", StringType()),
    StructField("timestamp", StringType())
])

# Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders_topic") \
    .load()

# Convert JSON → DataFrame
json_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# Apply filter
filtered_df = json_df.filter(
    (col("amount") > 200) &
    (col("order_status") == "success")
)

# Write partitioned by country
query = filtered_df.writeStream \
    .format("parquet") \
    .option("path", "s3a://etl-stream-project/processed/stream-output/") \
    .option("checkpointLocation", "s3a://etl-stream-project/checkpoints/stream/") \
    .partitionBy("country") \
    .start()

query.awaitTermination()
