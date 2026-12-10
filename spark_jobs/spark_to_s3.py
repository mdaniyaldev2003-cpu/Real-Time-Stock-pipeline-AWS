"""Finite Spark Structured Streaming run: Kafka -> S3 raw JSON.

The query uses trigger(availableNow=True), so Airflow can run it as a finite task.
A persistent S3 checkpoint makes subsequent runs resume from committed Kafka offsets.
"""
from __future__ import annotations

import os
import re
import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock_prices")
AWS_PROFILE = os.getenv("AWS_PROFILE", "real-ecommerce")
AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "ap-southeast-2"))
S3_BUCKET = os.getenv("S3_BUCKET_NAME", "dani-stock-pipeline-data")
RAW_PREFIX = os.getenv("S3_RAW_PREFIX", "raw/stock_prices").strip("/")
CHECKPOINT_PREFIX = os.getenv("S3_RAW_CHECKPOINT_PREFIX", "checkpoints/stock_prices_raw").strip("/")
MAX_OFFSETS = os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "10000")

# The AWS SDK bundle is intentionally NOT listed here. It is ~270 MB and the Ivy
# download is unreliable on slow networks, so it is loaded from a local jar instead.
PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5",
    "org.apache.hadoop:hadoop-aws:3.3.4",
])

# Downloaded manually into spark_jobs/jars/ (mounted into the Airflow container).
AWS_SDK_JAR = os.getenv(
    "AWS_SDK_JAR",
    "/opt/airflow/project/spark_jobs/jars/aws-java-sdk-bundle-1.12.262.jar",
)

SCHEMA = StructType([
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("change", DoubleType(), True),
    StructField("change_percent", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("open", DoubleType(), True),
    StructField("previous_close", DoubleType(), True),
    StructField("fetched_at", StringType(), True),
])


def discover_bucket_region() -> str:
    session = boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)
    location = session.client("s3").get_bucket_location(Bucket=S3_BUCKET).get("LocationConstraint")
    return location or "us-east-1"


def build_spark(region: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName("RealEcommerce-KafkaToS3Raw")
        .config("spark.jars.packages", PACKAGES)
        # Use the local AWS SDK jar and stop Ivy from resolving it as a hadoop-aws dependency.
        .config("spark.jars", AWS_SDK_JAR)
        .config("spark.jars.excludes", "com.amazonaws:aws-java-sdk-bundle")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def main() -> None:
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", S3_BUCKET):
        raise SystemExit("S3_BUCKET_NAME is not a valid bucket name. Check .env.")

    if not os.path.exists(AWS_SDK_JAR):
        raise SystemExit(f"AWS SDK jar not found: {AWS_SDK_JAR}")

    region = discover_bucket_region()
    print(f"Using S3 bucket s3://{S3_BUCKET}/ in region {region}")
    print(f"Kafka: {KAFKA_BROKER} | topic: {KAFKA_TOPIC}")
    spark = build_spark(region)
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .load()
    )

    parsed = (
        raw_stream
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), SCHEMA).alias("data"))
        .select("data.*")
        .filter(col("symbol").isNotNull() & col("price").isNotNull())
        .withColumn("event_time", current_timestamp())
        .withColumn("price_range", col("high") - col("low"))
    )

    output_path = f"s3a://{S3_BUCKET}/{RAW_PREFIX}/"
    checkpoint_path = f"s3a://{S3_BUCKET}/{CHECKPOINT_PREFIX}/"

    query = (
        parsed.writeStream
        .format("json")
        .outputMode("append")
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    print(f"Raw ingestion complete: {output_path}")
    spark.stop()


if __name__ == "__main__":
    main()