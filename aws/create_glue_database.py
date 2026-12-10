"""Create the Glue Data Catalog databases used by this project."""
from __future__ import annotations

import os
import boto3
from botocore.exceptions import ClientError

PROFILE = os.getenv("AWS_PROFILE", "real-ecommerce")
REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "ap-southeast-2"))
DATABASES = [os.getenv("ATHENA_DATABASE_RAW", "stock_data"), os.getenv("ATHENA_DATABASE_DBT", "stock_analytics")]


def main() -> None:
    session = boto3.Session(profile_name=PROFILE, region_name=REGION)
    glue = session.client("glue")
    for name in DATABASES:
        try:
            glue.create_database(DatabaseInput={"Name": name, "Description": "RealEcommerce stock pipeline data catalog"})
            print(f"Created Glue database: {name}")
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "AlreadyExistsException":
                print(f"Glue database already exists: {name}")
            else:
                raise


if __name__ == "__main__":
    main()
