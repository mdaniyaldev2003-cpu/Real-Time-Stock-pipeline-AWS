"""Verify AWS identity, S3 bucket access, and the actual bucket region."""
from __future__ import annotations

import os
import boto3

PROFILE = os.getenv("AWS_PROFILE", "real-ecommerce")
CONFIG_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "ap-southeast-2"))
BUCKET = os.getenv("S3_BUCKET_NAME", "dani-stock-pipeline-data")


def main() -> None:
    session = boto3.Session(profile_name=PROFILE, region_name=CONFIG_REGION)
    sts = session.client("sts")
    identity = sts.get_caller_identity()
    s3 = session.client("s3")
    s3.head_bucket(Bucket=BUCKET)
    location = s3.get_bucket_location(Bucket=BUCKET).get("LocationConstraint") or "us-east-1"

    print("AWS authentication: OK")
    print(f"Account: {identity['Account']}")
    print(f"IAM identity: {identity['Arn']}")
    print(f"S3 bucket access: OK ({BUCKET})")
    print(f"Actual bucket region: {location}")
    if location != CONFIG_REGION:
        print(f"WARNING: .env AWS_REGION is {CONFIG_REGION}; update it to {location} before starting the pipeline.")


if __name__ == "__main__":
    main()
