"""Register the Silver Parquet folder as an external Athena/Glue table."""
from __future__ import annotations

import os
import re
import time
import boto3

PROFILE = os.getenv("AWS_PROFILE", "real-ecommerce")
REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "ap-southeast-2"))
BUCKET = os.getenv("S3_BUCKET_NAME", "dani-stock-pipeline-data")
DATABASE = os.getenv("ATHENA_DATABASE_RAW", "stock_data")
WORKGROUP = os.getenv("ATHENA_WORKGROUP", "primary")
RESULT_PREFIX = os.getenv("ATHENA_QUERY_RESULTS_PREFIX", "athena-query-results").strip("/")
SILVER_PREFIX = os.getenv("S3_SILVER_PREFIX", "silver/stock_prices").strip("/")


def main() -> None:
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", BUCKET):
        raise ValueError("Invalid S3 bucket name in S3_BUCKET_NAME.")

    location = f"s3://{BUCKET}/{SILVER_PREFIX}/"
    output = f"s3://{BUCKET}/{RESULT_PREFIX}/"
    ddl = f"""CREATE EXTERNAL TABLE IF NOT EXISTS `{DATABASE}`.`stock_prices_silver` (
      `symbol` string,
      `price` double,
      `price_change` double,
      `price_change_percent` double,
      `high` double,
      `low` double,
      `open_price` double,
      `previous_close` double,
      `fetched_at` string,
      `event_time` timestamp,
      `price_range` double,
      `event_date` string
    )
    STORED AS PARQUET
    LOCATION '{location}'
    TBLPROPERTIES ('parquet.compress'='SNAPPY')"""

    session = boto3.Session(profile_name=PROFILE, region_name=REGION)
    athena = session.client("athena")
    response = athena.start_query_execution(
        QueryString=ddl,
        QueryExecutionContext={"Database": DATABASE, "Catalog": "AwsDataCatalog"},
        ResultConfiguration={"OutputLocation": output},
        WorkGroup=WORKGROUP,
    )
    query_id = response["QueryExecutionId"]
    print(f"Started Athena DDL query: {query_id}")

    deadline = time.time() + 180
    while time.time() < deadline:
        result = athena.get_query_execution(QueryExecutionId=query_id)
        status = result["QueryExecution"]["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            print(f"Athena table is ready: {DATABASE}.stock_prices_silver -> {location}")
            return
        if state in {"FAILED", "CANCELLED"}:
            raise RuntimeError(f"Athena DDL {state}: {status.get('StateChangeReason', 'No reason supplied')}")
        time.sleep(3)
    raise TimeoutError(f"Athena query {query_id} did not finish within 180 seconds.")


if __name__ == "__main__":
    main()
