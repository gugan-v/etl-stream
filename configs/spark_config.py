APP_NAME = "ETL-Pipeline"

SPARK_CONFIG = {
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.aws.credentials.provider": 
        "com.amazonaws.auth.InstanceProfileCredentialsProvider"
}
