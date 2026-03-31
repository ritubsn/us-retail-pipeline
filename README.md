# US Retail Batch Pipeline

End-to-end batch data pipeline for the Kaggle Superstore dataset using Terraform, Airflow, Spark, GCS, BigQuery, and Power BI, with automated tests and GitLab CI support.

## Objective

The objective of this project is to build an end-to-end retail data pipeline that automates data ingestion, transformation, cloud storage, warehousing, and dashboard reporting. It demonstrates how raw retail data can be converted into analytics-ready datasets and visualized in Power BI for business insights.

## What This Project Does

1. Downloads the retail dataset from Kaggle.
2. Stores raw data locally and uploads raw CSV to GCS.
3. Transforms data with PySpark (cleaning, typing, derived columns).
4. Writes curated parquet partitioned by `order_year` and `order_month`.
5. Uploads curated parquet files to GCS.
6. Loads curated data to BigQuery.
7. Builds staging and mart tables in BigQuery.
8. Connects Power BI to BigQuery marts for dashboarding.

## Tech Stack

- Orchestration: Airflow 2.9.3
- Processing: PySpark 3.5.1
- Storage: Google Cloud Storage
- Warehouse: BigQuery
- Dashboard: Power BI
- Infra: Terraform
- Local runtime: Docker Compose

## Architecture Diagram

The workflow below shows how data moves from ingestion to transformation, warehousing, and final visualization.

![Architecture Diagram](assets/dashboard/architecture.png)

## Repository Layout

```text
.
├── .gitlab-ci.yml
├── airflow_dags/
│   └── dags/
│       └── us_retail_batch_pipeline.py
├── assets/
├── common/
│   └── logging_utils.py
├── config/
├── data/
│   ├── raw/
│   └── curated/
├── docs/
├── environments/
├── keys/
├── requirements.txt
├── scripts/
│   └── download_kaggle_dataset.sh
├── spark/
│   └── jobs/
│       └── transform_us_retail.py
├── sql/
│   ├── staging/
│   │   └── create_stg_orders.sql
│   └── marts/
│       ├── create_mart_daily_sales.sql
│       └── create_mart_category_performance.sql
├── terraform/
├── tests/
│   ├── conftest.py
│   ├── test_logging_utils.py
│   └── test_smoke.py
├── docker-compose.yml
├── Dockerfile
├── Makefile
└── .env.example
```

## Prerequisites

- Terraform CLI
- Docker + Docker Compose
- Kaggle account + API key
- GCP project with:
  - GCS bucket
  - BigQuery dataset
  - Service account key JSON with GCS/BigQuery permissions
- Optional: Power BI Desktop

## Environment Setup

1. Provision infrastructure with Terraform.

```bash
cd terraform
terraform init
terraform plan -var="project_id=<your-project>" -var="bucket_name=<your-bucket>"
terraform apply -var="project_id=<your-project>" -var="bucket_name=<your-bucket>"
cd ..
```

2. Copy env file.

```bash
cp .env.example .env
```

3. Update `.env` values:

- `GCP_PROJECT_ID`
- `GCS_BUCKET`
- `BQ_DATASET`
- `GOOGLE_APPLICATION_CREDENTIALS=/opt/airflow/keys/gcp-sa.json`
- `KAGGLE_USERNAME`
- `KAGGLE_KEY`

Important local-path settings:

- `RAW_LOCAL_PATH=/opt/project/data/raw/SampleSuperstore.csv`
- `CURATED_LOCAL_PATH=/opt/project/data/curated/us_retail`

For local reliability, this project currently uses:

- `SPARK_MASTER_URL=local[*]`

4. Place service-account key in:

```text
keys/gcp-sa.json
```

## Start the Stack

```bash
make up
```

Airflow UI:

- URL: `http://localhost:8080`
- User: `admin`
- Password: `admin`

## Run the Pipeline

1. Open Airflow UI.
2. Enable DAG `us_retail_batch_pipeline`.
3. Trigger run manually, or wait for schedule.

### Recommended During Testing

Run one DAG run at a time to avoid overlaps. The DAG is configured with `max_active_runs=1`.

## Validate Success

### 1) Check DAG run status

```bash
docker compose exec airflow-scheduler airflow dags list-runs -d us_retail_batch_pipeline
```

Look for state `success`.

### 2) Check upload step logs

```bash
docker compose exec airflow-scheduler bash -lc 'find /opt/airflow/logs -type f | grep upload_curated_to_gcs | tail -1 | xargs tail -50'
```

Expected: uploads under partitioned paths like:

- `processed/us_retail/order_year=2016/order_month=9/...`

### 3) Check BigQuery load logs

```bash
docker compose exec airflow-scheduler bash -lc 'find /opt/airflow/logs -type f | grep load_to_bigquery | tail -1 | xargs tail -80'
```

## Data Model in BigQuery

Pipeline creates and populates:

- Raw table: `raw_orders`
- Staging table: `stg_orders`
- Mart tables:
  - `mart_daily_sales`
  - `mart_category_performance`

SQL files:

- `sql/staging/create_stg_orders.sql`
- `sql/marts/create_mart_daily_sales.sql`
- `sql/marts/create_mart_category_performance.sql`

## Dashboard

The visualization is made using Power BI. You can take a look into the finished dashboard here.

The final Dashboard can be found here:

[US Retail Dashboard](https://app.powerbi.com/links/9eTIcHrzTQ?ctid=e35ddf4b-c42e-44bc-b871-884ea82ec996&pbi_source=linkShare)

### Dashboard Highlights

- Sales trend by year and quarter
- Total sales by category
- Total profit by category
- Total sales by state

### Example Charts

Below are the main charts from the final dashboard.

| Chart | Preview |
| --- | --- |
| Total Sales by Category | ![Total Sales by Category](assets/dashboard/total-sales-by-category.png) |
| Sales by Year and Quarter | ![Sales by Year and Quarter](assets/dashboard/sales-by-year-quarter.png) |
| Total Profit by Category | ![Total Profit by Category](assets/dashboard/total-profit-by-category.png) |
| Total Sales by State | ![Total Sales by State](assets/dashboard/total-sales-by-state.png) |

### Suggested Visuals

1. Line chart: `total_sales` by `order_date`
2. Line chart: `total_profit` by `order_date`
3. Bar chart: `total_sales` by `category`
4. Bar chart: `profit_margin` by `sub_category`
5. Map or bar chart: `total_sales` by `state`
6. KPI cards:
   - Total Sales
   - Total Profit
   - Order Count

### Recommended Filters

- `order_date`
- `region`
- `state`
- `category`

## Local Commands

```bash
make help
make up
make down
make rebuild
make logs-airflow
make test
make lint
make spark-local
```

## Troubleshooting

### `conn_id google_cloud_default isn't defined`

- This is auto-created by `airflow-init` in `docker-compose.yml`.
- Recreate init/service if needed:

```bash
docker compose up -d --force-recreate airflow-init airflow-scheduler airflow-webserver
```

### Spark transform writes `__HIVE_DEFAULT_PARTITION__`

- Caused by date parse mismatch.
- Fixed in `spark/jobs/transform_us_retail.py` by supporting `yyyy-MM-dd` and `M/d/yyyy`.

### BigQuery load says URI not found with wildcard

- Load now uses exact uploaded parquet URIs via XCom from `upload_curated_to_gcs`.

### Multiple DAG runs interfere with each other

- Keep single active run during testing.
- DAG already sets `max_active_runs=1`.

## Security Notes

- Never commit real secrets in `.env`.
- Use service-account key with least privilege.
- For production, move secrets to Secret Manager or CI/CD secret store.

## Special Thanks

Special thanks to [Data Engineering Zoomcamp 2026](https://github.com/DataTalksClub/data-engineering-zoomcamp) for the learning resources, guidance, and inspiration behind this project.
