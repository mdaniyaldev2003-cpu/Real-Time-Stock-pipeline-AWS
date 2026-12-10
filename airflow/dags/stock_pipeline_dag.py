"""Orchestrate Kafka -> S3 Raw -> S3 Silver -> Glue/Athena -> dbt.

Start the local Finnhub producer first. Trigger this DAG manually in Airflow.
"""
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_PYTHON = "/opt/airflow/project-venv/bin/python"
PROJECT_ROOT = "/opt/airflow/project"
DBT = "/opt/airflow/project-venv/bin/dbt"

with DAG(
    dag_id="stock_pipeline_aws",
    description="Finnhub -> Kafka -> Spark -> S3 -> Glue/Athena -> dbt",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["kafka", "spark", "aws", "s3", "glue", "athena", "dbt"],
) as dag:
    check_aws = BashOperator(
        task_id="check_aws_and_bucket",
        bash_command=f"{PROJECT_PYTHON} {PROJECT_ROOT}/scripts/check_aws.py",
    )

    create_catalog_databases = BashOperator(
        task_id="create_glue_databases",
        bash_command=f"{PROJECT_PYTHON} {PROJECT_ROOT}/aws/create_glue_database.py",
    )

    ingest_kafka_to_raw_s3 = BashOperator(
        task_id="spark_kafka_to_raw_s3",
        bash_command=f"{PROJECT_PYTHON} {PROJECT_ROOT}/spark_jobs/spark_to_s3.py",
        execution_timeout=timedelta(hours=1),
    )

    transform_raw_to_silver = BashOperator(
        task_id="spark_raw_to_silver_parquet",
        bash_command=f"{PROJECT_PYTHON} {PROJECT_ROOT}/spark_jobs/spark_transformations.py",
        execution_timeout=timedelta(hours=1),
    )

    register_silver_table = BashOperator(
        task_id="register_silver_table_in_athena",
        bash_command=f"{PROJECT_PYTHON} {PROJECT_ROOT}/aws/ensure_athena_table.py",
    )

    dbt_build = BashOperator(
        task_id="dbt_build_and_test",
        bash_command=(
            f"{DBT} build --project-dir {PROJECT_ROOT}/dbt_project "
            f"--profiles-dir {PROJECT_ROOT}/dbt_project/profiles --target dev"
        ),
        execution_timeout=timedelta(hours=1),
    )

    check_aws >> create_catalog_databases >> ingest_kafka_to_raw_s3 >> transform_raw_to_silver >> register_silver_table >> dbt_build
