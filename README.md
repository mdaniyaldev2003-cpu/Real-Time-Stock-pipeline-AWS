# Real-Time Stock Data Engineering Pipeline on AWS

A Docker-based data engineering project that collects stock quotes from the [Finnhub API](https://finnhub.io/), publishes events to Apache Kafka, processes them with Apache Spark, and stores the results in an Amazon S3 data lake. The curated data is cataloged in AWS Glue, queried with Amazon Athena, and transformed into analytics models with dbt. Apache Airflow orchestrates the pipeline.

> **Processing model:** The producer can publish quotes at a configurable interval, while the Kafka-to-S3 Spark job uses `trigger(availableNow=True)`. It processes the records available when the job starts and then exits. This is a near-real-time, micro-batch workflow—not a permanently running Spark stream.

## Architecture

```mermaid
flowchart LR
    A[Finnhub API] --> B[Python Kafka producer]
    B --> C[(Kafka: stock_prices)]
    C --> D[Spark: Kafka to Raw]
    D --> E[(Amazon S3: Raw JSON)]
    E --> F[Spark: Raw to Silver]
    F --> G[(Amazon S3: Silver Parquet)]
    G --> H[AWS Glue Data Catalog]
    H --> I[Amazon Athena]
    I --> J[dbt staging and marts]
    K{{Apache Airflow DAG}} -. orchestrates .-> D
    K -. orchestrates .-> F
    K -. orchestrates .-> H
    K -. runs .-> J
```

## Technology stack

| Area | Technology |
|---|---|
| Source | Finnhub stock quotes API |
| Ingestion | Python, `kafka-python`, Apache Kafka (KRaft mode) |
| Processing | Apache Spark 3.5, PySpark, Structured Streaming and batch transformations |
| Data lake | Amazon S3 — Raw JSON and Silver Parquet |
| Catalog | AWS Glue Data Catalog |
| SQL analytics | Amazon Athena |
| Data modeling | dbt Core with `dbt-athena` |
| Orchestration | Apache Airflow 2.x with LocalExecutor |
| Metadata database | PostgreSQL |
| Local runtime | Docker Compose |

## Data lake and analytics layers

| Layer | Location / relation | Format or materialization |
|---|---|---|
| Raw | `s3://<bucket>/raw/stock_prices/` | JSON from the Kafka-to-S3 Spark job |
| Silver | `s3://<bucket>/silver/stock_prices/` | Cleaned Parquet with Snappy compression |
| Source table | `stock_data.stock_prices_silver` | Glue/Athena external table over Silver |
| dbt staging | `stock_analytics.stg_stock_prices` | dbt view |
| dbt mart | `stock_analytics.fct_daily_stock_metrics` | dbt table with daily metrics by symbol |

The S3 bucket name and prefixes are configurable. Replace `<bucket>` with the bucket configured for your environment.

## Airflow workflow

The DAG is named **`stock_pipeline_aws`**.

| Task | Responsibility |
|---|---|
| `check_aws_and_bucket` | Checks AWS credentials and access to the configured S3 bucket. |
| `create_glue_databases` | Creates the `stock_data` and `stock_analytics` Glue databases when needed. |
| `spark_kafka_to_raw_s3` | Reads available Kafka messages and writes the Raw JSON data to S3. |
| `spark_raw_to_silver_parquet` | Cleans, deduplicates, and writes the Silver Parquet data. |
| `register_silver_table_in_athena` | Registers the Silver location as a Glue/Athena external table. |
| `dbt_build_and_test` | Builds dbt models and executes configured data quality tests. |

## Repository structure

```text
.
├── airflow/
│   └── dags/                 # stock_pipeline_aws DAG
├── spark_jobs/
│   ├── jars/                 # Local AWS SDK JAR; downloaded during setup
│   ├── spark_to_s3.py        # Kafka -> S3 Raw
│   └── spark_transformations.py  # Raw -> Silver
├── aws/                      # Glue database and Athena table helpers
├── scripts/                  # AWS connectivity checks
├── dbt_project/              # dbt models, sources, tests, and profiles
├── producers/                # Finnhub -> Kafka producer
├── Dockerfile
├── docker-compose.yml
├── start.bat                 # Windows one-click startup
└── stop.bat                  # Windows shutdown
```

## Prerequisites

- Docker Desktop with at least **5 GB of RAM available to Docker**. More may be helpful for Spark workloads.
- An AWS account and an S3 bucket in a supported region.
- An AWS IAM identity with the required S3, Glue, and Athena permissions.
- AWS CLI configured locally.
- A Finnhub API key.
- Python for running the producer on the host machine.

## Setup

### 1. Configure the AWS CLI profile

The default profile name used by this project is `real-ecommerce`.

```bash
aws configure --profile real-ecommerce
```

The Docker Compose configuration mounts the local AWS credentials directory into the relevant container as read-only. On Linux or macOS, replace `${USERPROFILE}` with `${HOME}` in `docker-compose.yml` where required.

### 2. Configure environment variables

Create a `.env` file in the project root. Set your own bucket name and Finnhub API key; do not commit this file.

```dotenv
S3_BUCKET_NAME=your-unique-bucket-name
AWS_PROFILE=real-ecommerce
AWS_REGION=ap-southeast-2
FINNHUB_API_KEY=your_finnhub_key
KAFKA_BOOTSTRAP_SERVERS=localhost:9094
```

The producer runs on the host, so `KAFKA_BOOTSTRAP_SERVERS` must use the host-published Kafka port (`localhost:9094` in this configuration). Spark runs inside Docker and connects to Kafka using the internal address `kafka:29092`.

Other configurable variables include `STOCK_SYMBOLS` (default: `AAPL,MSFT,GOOGL`), `FETCH_INTERVAL_SECONDS` (default: `10`), `KAFKA_TOPIC`, `ATHENA_WORKGROUP`, `ATHENA_DATABASE_RAW`, `ATHENA_DATABASE_DBT`, `ATHENA_QUERY_RESULTS_PREFIX`, `S3_RAW_PREFIX`, `S3_SILVER_PREFIX`, `S3_DBT_PREFIX`, `SPARK_MAX_OFFSETS_PER_TRIGGER`, and `AIRFLOW_SECRET_KEY`.

### 3. Download the AWS SDK JAR

The AWS SDK bundle is intentionally not stored in Git because of its size. Download it once into `spark_jobs/jars/`.

**Windows PowerShell:**

```powershell
New-Item -ItemType Directory -Force spark_jobs\jars | Out-Null
curl.exe -L -C - --retry 30 --retry-delay 5 --retry-all-errors -o spark_jobs\jars\aws-java-sdk-bundle-1.12.262.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
```

**Linux / macOS:**

```bash
mkdir -p spark_jobs/jars
curl -L -C - --retry 30 --retry-delay 5 --retry-all-errors \
  -o spark_jobs/jars/aws-java-sdk-bundle-1.12.262.jar \
  https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
```

The command supports resuming an interrupted download. Run it again if the download is interrupted.

### 4. Build and start the Docker services

```bash
docker compose up -d --build
docker compose ps
```

## Start the project on Windows

After configuring the AWS profile and `.env`, run `start.bat`. According to the project startup workflow, it starts Docker Desktop if needed, downloads the AWS SDK JAR on the first run, starts the containers, opens the Finnhub producer in a separate window, triggers the `stock_pipeline_aws` DAG, and opens Airflow.

- Airflow: [http://localhost:8090](http://localhost:8090)
- Local development login: `airflow` / `airflow`

Run `stop.bat` to stop the producer and Docker containers. Stopping the local stack does not delete data already stored in S3.

## Run the pipeline manually

### 1. Install and start the Finnhub producer

Create a virtual environment and install the producer dependencies:

```bash
python -m venv .venv
```

Activate it on Windows:

```powershell
.venv\Scripts\Activate.ps1
```

Or on Linux/macOS:

```bash
source .venv/bin/activate
```

Install dependencies and start the producer:

```bash
pip install kafka-python requests python-dotenv
python producers/kafka_producer_finnhub.py
```

The producer publishes to the host Kafka endpoint (`localhost:9094`). Keep it running while you execute the Airflow workflow.

### 2. Trigger the Airflow DAG

Open [Airflow](http://localhost:8090), sign in using the local development credentials, unpause `stock_pipeline_aws`, and trigger it.

Alternatively, use the CLI:

```bash
docker compose exec airflow-scheduler airflow dags unpause stock_pipeline_aws
docker compose exec airflow-scheduler airflow dags trigger stock_pipeline_aws
```

### 3. Query the dbt mart in Athena

Configure the Athena query result location as `s3://YOUR_BUCKET/athena-query-results/`, then run:

```sql
SELECT
    quote_date,
    symbol,
    quote_count,
    latest_observed_price
FROM stock_analytics.fct_daily_stock_metrics
ORDER BY quote_date DESC, symbol;
```

### Run individual pipeline steps

The following commands run the Spark and dbt steps directly inside the Airflow scheduler container:

```bash
docker compose exec airflow-scheduler bash -c "cd /opt/airflow/project && /opt/airflow/project-venv/bin/python spark_jobs/spark_to_s3.py"

docker compose exec airflow-scheduler bash -c "cd /opt/airflow/project && /opt/airflow/project-venv/bin/python spark_jobs/spark_transformations.py"

docker compose exec airflow-scheduler bash -c "cd /opt/airflow/project && /opt/airflow/project-venv/bin/python aws/ensure_athena_table.py"

docker compose exec airflow-scheduler bash -c "/opt/airflow/project-venv/bin/dbt build --project-dir /opt/airflow/project/dbt_project --profiles-dir /opt/airflow/project/dbt_project/profiles --target dev"
```

## Design decisions

- **Bounded Spark processing:** The Kafka-to-Raw query uses `trigger(availableNow=True)`. It consumes the records available to that run and exits, which makes it suitable for execution as an Airflow task.
- **Checkpointed Kafka ingestion:** A checkpoint stored in S3 tracks processed Kafka offsets. Keep the checkpoint location between runs so the query can resume from its recorded progress. Deleting or changing the checkpoint can cause previously processed messages to be read again.
- **Event-time semantics:** `event_time` in the Raw and Silver layers represents Spark ingestion time and may be identical across records in a batch. The source quote timestamp is `fetched_at`; dbt parses it into `fetched_ts` and `quote_date` for time-based reporting.
- **Silver rebuild strategy:** For the current project scale, each run rebuilds Silver from the available Raw files and removes duplicates using `(symbol, fetched_at)`. For larger datasets, this can be evolved into incremental and partitioned processing.
- **Data quality:** Configured dbt tests include `not_null` checks on source and mart columns.

## Troubleshooting

| Symptom | Likely cause and suggested action |
|---|---|
| Spark reports `Answer from Java side is empty` | Docker may be out of memory. Increase the memory available to Docker/WSL2. A sample `%UserProfile%\.wslconfig` configuration is `memory=5GB` and `swap=6GB`; then run `wsl --shutdown` and restart Docker Desktop. |
| AWS SDK JAR download fails with a connection reset | Re-run the download command. It uses `-C -` to resume an interrupted download. |
| Glue returns `AccessDenied` (for example, `glue:GetTableVersions`) | Review the IAM identity's Glue table/database/partition permissions and Athena query permissions. Grant only the permissions the project requires. |
| AWS endpoint or DNS resolution error | Check AWS region/profile configuration and Docker network connectivity. Restart Docker Desktop if its DNS/networking is stuck. |
| Athena's Run button is disabled | Configure the Athena query result location and select the `stock_data` database or the database containing the target relation. |
| Airflow task is killed after a heartbeat timeout | Check available Docker memory and the scheduler settings. This project uses `LOCAL_TASK_JOB_HEARTBEAT_SEC=30` and `SCHEDULER_ZOMBIE_TASK_THRESHOLD=1800`. |

## Security

- Never commit `.env`, Finnhub API keys, AWS credentials, or other secrets.
- Keep AWS credentials outside the repository and mount them read-only into containers.
- Use an IAM identity scoped to the S3, Glue, and Athena actions needed by the pipeline.
- Change the default Airflow credentials before exposing the service beyond local development. The `airflow` / `airflow` credentials are for local development only.
- Do not publish Athena query output locations or bucket contents if they contain data you do not intend to make public.

## Future improvements

- Convert the Silver rebuild into incremental, partitioned writes.
- Add a scheduled producer/service deployment for continuous ingestion.
- Expand dbt tests, freshness checks, and analytical marts.
- Add automated CI checks for Python code and dbt project validation.
