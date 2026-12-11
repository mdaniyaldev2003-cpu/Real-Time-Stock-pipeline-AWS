# Real-Time Stock Data Engineering Pipeline (AWS)

An end-to-end, orchestrated data pipeline that ingests live stock quotes from the
[Finnhub](https://finnhub.io/) API, streams them through **Kafka**, lands them in an **S3 data lake**
with **Spark** (Raw JSON -> Silver Parquet), catalogs them in the **AWS Glue Data Catalog**, queries them
with **Amazon Athena**, and models them with **dbt**. Everything is orchestrated by **Apache Airflow**
and runs locally in **Docker**.

## Architecture

```mermaid
flowchart LR
    A[Finnhub API] --> B[Kafka producer]
    B --> C[(Kafka topic: stock_prices)]
    C --> D[Spark: Kafka to Raw]
    D --> E[(S3 raw/ - JSON)]
    E --> F[Spark: Raw to Silver]
    F --> G[(S3 silver/ - Parquet)]
    G --> H[Glue Data Catalog + Athena table]
    H --> I[dbt models and tests]
    J{{Airflow DAG}} -.-> D
    J -.-> F
    J -.-> H
    J -.-> I
```

## Tech stack

| Layer | Technology |
|---|---|
| Ingestion | Python, Finnhub API, Apache Kafka (KRaft mode) |
| Processing | Apache Spark 3.5 (PySpark Structured Streaming and batch) |
| Storage | Amazon S3 (Raw JSON, Silver Parquet) |
| Catalog and query | AWS Glue Data Catalog, Amazon Athena |
| Transformation and tests | dbt (`dbt-athena`) |
| Orchestration | Apache Airflow 2.x (LocalExecutor, Postgres metadata DB) |
| Runtime | Docker Compose |

## Data layers

| Layer | Location | Format |
|---|---|---|
| Raw | `s3://<bucket>/raw/stock_prices/` | JSON (Spark streaming sink) |
| Silver | `s3://<bucket>/silver/stock_prices/` | Parquet (Snappy) |
| Catalog table | `stock_data.stock_prices_silver` | External table over Silver |
| Staging | `stock_analytics.stg_stock_prices` | dbt view |
| Mart | `stock_analytics.fct_daily_stock_metrics` | dbt table (daily metrics per symbol) |

## Airflow DAG: `stock_pipeline_aws`

| Task | What it does |
|---|---|
| `check_aws_and_bucket` | Verifies AWS credentials and bucket access |
| `create_glue_databases` | Creates the Glue databases (`stock_data`, `stock_analytics`) |
| `spark_kafka_to_raw_s3` | Reads Kafka and writes JSON to the Raw layer |
| `spark_raw_to_silver_parquet` | Cleans, deduplicates and writes the Silver Parquet layer |
| `register_silver_table_in_athena` | Registers the Silver folder as an Athena/Glue external table |
| `dbt_build_and_test` | Builds the dbt models and runs the data quality tests |

## Project structure

```
.
├── airflow/dags/        # Airflow DAG (stock_pipeline_aws)
├── spark_jobs/          # spark_to_s3.py (Kafka -> Raw), spark_transformations.py (Raw -> Silver)
│   └── jars/            # local AWS SDK jar (not committed, see setup)
├── aws/                 # Glue database and Athena table helper scripts
├── scripts/             # AWS connectivity check
├── dbt_project/         # dbt models, sources, tests, profiles
├── producers/           # Finnhub -> Kafka producer (runs on the host)
├── Dockerfile
└── docker-compose.yml
```

## Prerequisites

- Docker Desktop with at least **5 GB of RAM** available to Docker (see Troubleshooting)
- An AWS account with an S3 bucket, and an IAM user allowed to use S3, Glue and Athena
- An AWS CLI profile for that user (default name used here: `real-ecommerce`)
- A Finnhub API key

## Setup

**1. Configure the AWS profile**

```bash
aws configure --profile real-ecommerce
```

The compose file mounts your local `~/.aws` folder into the Airflow container (read-only).
On Linux or macOS, replace `${USERPROFILE}` with `${HOME}` in `docker-compose.yml`.

**2. Create an `.env` file** (optional overrides; defaults are in `docker-compose.yml`)

```
S3_BUCKET_NAME=your-unique-bucket-name
AWS_PROFILE=real-ecommerce
AWS_REGION=ap-southeast-2
FINNHUB_API_KEY=your_finnhub_key
KAFKA_BOOTSTRAP_SERVERS=localhost:9094
```

`KAFKA_BOOTSTRAP_SERVERS` is used by the producer running on the host. Kafka is published on host port `9094`
(the producer's built-in default is `localhost:9092`, which does not match this compose file).
Inside Docker, the Spark jobs use `kafka:29092`.

Other optional variables: `STOCK_SYMBOLS` (default `AAPL,MSFT,GOOGL`), `FETCH_INTERVAL_SECONDS` (default `10`),
`KAFKA_TOPIC`, `ATHENA_WORKGROUP`, `ATHENA_DATABASE_RAW`, `ATHENA_DATABASE_DBT`,
`ATHENA_QUERY_RESULTS_PREFIX`, `S3_RAW_PREFIX`, `S3_SILVER_PREFIX`, `S3_DBT_PREFIX`,
`SPARK_MAX_OFFSETS_PER_TRIGGER`, `AIRFLOW_SECRET_KEY`.

**3. Download the AWS SDK jar (one time)**

The `aws-java-sdk-bundle` jar is about 270 MB and is loaded from disk because downloading it through Ivy
is unreliable on slow networks. It is intentionally not committed to Git.

```powershell
New-Item -ItemType Directory -Force spark_jobs\jars | Out-Null
curl.exe -L -C - --retry 30 --retry-delay 5 --retry-all-errors -o spark_jobs\jars\aws-java-sdk-bundle-1.12.262.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
```

```bash
mkdir -p spark_jobs/jars
curl -L -C - --retry 30 --retry-delay 5 --retry-all-errors -o spark_jobs/jars/aws-java-sdk-bundle-1.12.262.jar \
  https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
```

If the download is interrupted, run the same command again; it resumes where it stopped.

**4. Start the stack**

```bash
docker compose up -d --build
docker compose ps
```

## One-click start (Windows)

After setup steps 1 and 2 (AWS profile and `.env`), double-click `start.bat`. It starts Docker Desktop if needed,
downloads the AWS SDK jar on the first run, starts the containers, launches the Finnhub producer in its own window,
triggers the `stock_pipeline_aws` DAG and opens Airflow at http://localhost:8090. Double-click `stop.bat` to stop the
producer and the containers (data in S3 is kept).

## Run the pipeline

1. Start the Finnhub producer on the host (it publishes to `localhost:9094`). Install its dependencies once:

   ```bash
   python -m venv .venv
   # Windows: .venv\Scripts\activate    Linux/macOS: source .venv/bin/activate
   pip install kafka-python requests python-dotenv
   ```

   Then run it:

   ```bash
   python producers/kafka_producer_finnhub.py
   ```

2. Open Airflow at http://localhost:8090 (user `airflow`, password `airflow`, local development only),
   unpause `stock_pipeline_aws` and trigger it. Or from the command line:

   ```bash
   docker compose exec airflow-scheduler airflow dags unpause stock_pipeline_aws
   docker compose exec airflow-scheduler airflow dags trigger stock_pipeline_aws
   ```

3. Verify the result in Athena (set the query result location to `s3://YOUR_BUCKET/athena-query-results/`):

   ```sql
   SELECT quote_date, symbol, quote_count, latest_observed_price
   FROM stock_analytics.fct_daily_stock_metrics
   ORDER BY quote_date DESC, symbol;
   ```

### Run each step manually

```bash
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/project && /opt/airflow/project-venv/bin/python spark_jobs/spark_to_s3.py"
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/project && /opt/airflow/project-venv/bin/python spark_jobs/spark_transformations.py"
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/project && /opt/airflow/project-venv/bin/python aws/ensure_athena_table.py"
docker compose exec airflow-scheduler bash -c "/opt/airflow/project-venv/bin/dbt build --project-dir /opt/airflow/project/dbt_project --profiles-dir /opt/airflow/project/dbt_project/profiles --target dev"
```

## Design notes

- **Finite streaming job.** The Kafka -> Raw job uses `trigger(availableNow=True)`, so it processes what is
  available and exits. This makes it safe to run as an Airflow task. A checkpoint on S3 stores the committed
  Kafka offsets, so re-runs only process new messages.
- **Event time.** `event_time` in the Raw and Silver layers is the Spark ingestion time (identical for a
  whole batch). The real quote time is `fetched_at`, which dbt parses into `fetched_ts` and `quote_date`
  for all time-based metrics.
- **Silver rebuild.** For this small dataset, each run rebuilds Silver from all Raw files and removes
  duplicates on `(symbol, fetched_at)`. This can become incremental and partitioned as data grows.
- **Data quality.** dbt tests check `not_null` on the source and on the mart columns.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| Spark job dies with `Answer from Java side is empty` | Docker ran out of memory. Give WSL2 more RAM in `%UserProfile%\.wslconfig` (`memory=5GB`, `swap=6GB`), run `wsl --shutdown`, restart Docker Desktop. |
| Jar download fails with `Connection reset` | Use the manual jar download in the setup section. |
| `AccessDenied` from Glue (for example `glue:GetTableVersions`) | Add Glue table/partition permissions and the Athena query permissions to the IAM user. Use a managed policy if the inline policy size limit is hit. |
| `Could not connect to the endpoint URL` / name resolution error | Docker DNS problem. Restart Docker Desktop, or add `dns: [8.8.8.8, 1.1.1.1]` to the Airflow services. |
| Athena "Run" button is disabled | Set the query result location in the Athena settings and select the `stock_data` database. |
| Task killed by heartbeat timeout | The compose file sets `LOCAL_TASK_JOB_HEARTBEAT_SEC=30` and `SCHEDULER_ZOMBIE_TASK_THRESHOLD=1800`. Make sure Docker has enough memory. |

## Security notes

- Never commit `.env`, AWS credentials or API keys.
- The default Airflow credentials (`airflow` / `airflow`) are for local development only.

## Possible improvements

- Incremental, partitioned Silver writes
- Scheduled DAG runs and a continuously running producer
- More dbt tests and additional marts
- CI checks for Python and dbt
