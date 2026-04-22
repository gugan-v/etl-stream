
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("BatchETL") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.InstanceProfileCredentialsProvider") \
    .getOrCreate()

# STEP 1: READ RAW (multiLine because file is a JSON array)
raw_df = spark.read.option("multiLine", "true").json("s3a://etl-stream-project/raw/")

# STEP 2: FILTER
processed_df = raw_df.filter(
    (col("amount") > 200) &
    (col("order_status") == "success")
)

# STEP 3: WRITE PROCESSED
processed_df.write.mode("overwrite").parquet(
    "s3a://etl-stream-project/processed/stream-output/"
)

