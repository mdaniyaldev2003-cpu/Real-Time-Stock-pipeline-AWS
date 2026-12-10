"""Batch transformation: S3 raw JSON -> S3 Silver Parquet.

For this learning project, each run rebuilds the small Silver dataset from all
available Raw files. Later, this can be upgraded to incremental/partitioned
writes when the data volume justifies the extra complexity.
"""
from __future__ import annotations

import os
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

AWS_PROFILE = os.getenv("AWS_PROFILE", "real-ecommerce")
AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "ap-southeast-2"))
S3_BUCKET = os.getenv("S3_BUCKET_NAME", "dani-stock-pipeline-data")
RAW_PREFIX = os.getenv("S3_RAW_PREFIX", "raw/stock_prices").strip("/")
SILVER_PREFIX = os.getenv("S3_SILVER_PREFIX", "silver/stock_prices").strip("/")

# The AWS SDK bundle is intentionally NOT listed here. It is ~270 MB and the Ivy
# download is unreliable on slow networks, so it is loaded from a local jar instead.
PACKAGES = ",".join([
    "org.apache.hadoop:hadoop-aws:3.3.4",
])

# Downloaded manually into spark_jobs/jars/ (mounted into the Airflow container).
AWS_SDK_JAR = os.getenv(
    "AWS_SDK_JAR",
    "/opt/airflow/project/spark_jobs/jars/aws-java-sdk-bundle-1.12.262.jar",
)

RAW_SCHEMA = StructType([
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("change", DoubleType(), True),
    StructField("change_percent", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("open", DoubleType(), True),
    StructField("previous_close", DoubleType(), True),
    StructField("fetched_at", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("price_range", DoubleType(), True),
])


def main() -> None:
    if not os.path.exists(AWS_SDK_JAR):
        raise SystemExit(f"AWS SDK jar not found: {AWS_SDK_JAR}")

    session = boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)
    bucket_region = session.client("s3").get_bucket_location(Bucket=S3_BUCKET).get("LocationConstraint") or "us-east-1"
    spark = (
        SparkSession.builder
        .appName("RealEcommerce-RawToSilver")
        # Keep the local run light: Docker Desktop on Windows has limited CPU/RAM.
        .config("spark.master", "local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.executor.heartbeatInterval", "60s")
        .config("spark.network.timeout", "300s")
        .config("spark.jars.packages", PACKAGES)
        # Use the local AWS SDK jar and stop Ivy from resolving it as a hadoop-aws dependency.
        .config("spark.jars", AWS_SDK_JAR)
        .config("spark.jars.excludes", "com.amazonaws:aws-java-sdk-bundle")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
        .config("spark.hadoop.fs.s3a.endpoint.region", bucket_region)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_path = f"s3a://{S3_BUCKET}/{RAW_PREFIX}/"
    silver_path = f"s3a://{S3_BUCKET}/{SILVER_PREFIX}/"
    try:
        raw_df = spark.read.schema(RAW_SCHEMA).json(raw_path)
        if not raw_df.take(1):
            raise RuntimeError(f"No raw records found at {raw_path}. Start the Finnhub producer, publish data, then trigger the DAG again.")

        silver_df = (
            raw_df
            .filter(col("symbol").isNotNull() & col("price").isNotNull())
            .withColumn("event_time", to_timestamp(col("event_time")))
            .withColumn("event_date", date_format(col("event_time"), "yyyy-MM-dd"))
            .dropDuplicates(["symbol", "fetched_at"])
            .select(
                "symbol", "price",
                col("change").alias("price_change"),
                col("change_percent").alias("price_change_percent"),
                "high", "low",
                col("open").alias("open_price"),
                "previous_close", "fetched_at", "event_time", "price_range", "event_date",
            )
        )
        record_count = silver_df.count()
        if record_count == 0:
            raise RuntimeError("Raw data was found, but no valid stock records remained after cleaning.")

        (silver_df.write.mode("overwrite").format("parquet").option("compression", "snappy").save(silver_path))
        print(f"Silver transformation complete: {record_count} rows -> {silver_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()