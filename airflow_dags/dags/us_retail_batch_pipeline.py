from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import TaskInstance
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

from common.logging_utils import LogContext, configure_json_logger, emit_event

PROJECT_ROOT = "/opt/project"

RAW_LOCAL_PATH = os.getenv(
    "RAW_LOCAL_PATH",
    f"{PROJECT_ROOT}/data/raw/SampleSuperstore.csv",
)
CURATED_LOCAL_PATH = os.getenv(
    "CURATED_LOCAL_PATH",
    f"{PROJECT_ROOT}/data/curated/us_retail",
)
LOG_DIR = os.getenv("JSON_LOG_DIR", f"{PROJECT_ROOT}/logs")

SQL_ROOT = Path(f"{PROJECT_ROOT}/sql")
STAGING_SQL_DIR = SQL_ROOT / "staging"
MARTS_SQL_DIR = SQL_ROOT / "marts"

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "your-gcp-project")
BQ_DATASET = os.getenv("BQ_DATASET", "us_retail")
BQ_LOCATION = os.getenv("BQ_LOCATION", "US")
GCP_CONN_ID = os.getenv("GCP_CONN_ID", "google_cloud_default")

GCS_BUCKET = os.getenv("GCS_BUCKET", "your-gcs-bucket")
RAW_GCS_OBJECT = os.getenv(
    "RAW_GCS_OBJECT",
    "raw/us_retail/SampleSuperstore.csv",
)
CURATED_GCS_PREFIX = os.getenv(
    "CURATED_GCS_PREFIX",
    "processed/us_retail",
)

RAW_TABLE_ID = os.getenv("RAW_TABLE_ID", "raw_orders")
WRITE_DISPOSITION = os.getenv("BQ_WRITE_DISPOSITION", "WRITE_TRUNCATE")

logger = configure_json_logger("airflow_pipeline", log_dir=LOG_DIR)


def _task_context(ti: TaskInstance) -> LogContext:
    return LogContext(
        pipeline="us_retail_batch_pipeline",
        component="airflow",
        task=ti.task_id,
        run_id=ti.run_id,
    )


def log_pipeline_event(status: str, event: str, **kwargs) -> None:
    ti = kwargs["ti"]
    emit_event(
        logger,
        event=event,
        status=status,
        context=_task_context(ti),
        message=f"{event}: {status}",
    )


def task_retry_callback(context: dict) -> None:
    ti = context["ti"]
    emit_event(
        logger,
        event="task_retry",
        status="retrying",
        severity="WARNING",
        context=_task_context(ti),
        message=f"Task {ti.task_id} retrying",
        retry_number=ti.try_number,
        max_retries=ti.max_tries,
    )


def task_failure_callback(context: dict) -> None:
    ti = context["ti"]
    exception = context.get("exception")
    emit_event(
        logger,
        event="task_failure",
        status="failed",
        severity="ERROR",
        context=_task_context(ti),
        message=f"Task {ti.task_id} failed",
        error=str(exception) if exception else "unknown",
    )


def upload_raw_file_to_gcs(**kwargs) -> None:
    ti = kwargs["ti"]
    context = _task_context(ti)

    emit_event(
        logger,
        event="gcs_upload_raw",
        status="started",
        context=context,
        local_path=RAW_LOCAL_PATH,
        bucket=GCS_BUCKET,
        object_name=RAW_GCS_OBJECT,
    )

    hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
    hook.upload(
        bucket_name=GCS_BUCKET,
        object_name=RAW_GCS_OBJECT,
        filename=RAW_LOCAL_PATH,
    )

    emit_event(
        logger,
        event="gcs_upload_raw",
        status="completed",
        context=context,
        local_path=RAW_LOCAL_PATH,
        bucket=GCS_BUCKET,
        object_name=RAW_GCS_OBJECT,
    )


def upload_curated_dir_to_gcs(**kwargs) -> None:
    ti = kwargs["ti"]
    context = _task_context(ti)

    hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
    base = Path(CURATED_LOCAL_PATH)

    if not base.exists():
        raise FileNotFoundError(f"Curated path does not exist: {CURATED_LOCAL_PATH}")

    parquet_files = sorted(base.rglob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files found under: {CURATED_LOCAL_PATH}")

    emit_event(
        logger,
        event="gcs_upload_curated",
        status="started",
        context=context,
        file_count=len(parquet_files),
        local_path=CURATED_LOCAL_PATH,
        bucket=GCS_BUCKET,
        gcs_prefix=CURATED_GCS_PREFIX,
    )

    uploaded_uris: list[str] = []

    for file_path in parquet_files:
        relative_path = file_path.relative_to(base).as_posix()
        object_name = f"{CURATED_GCS_PREFIX}/{relative_path}"

        hook.upload(
            bucket_name=GCS_BUCKET,
            object_name=object_name,
            filename=str(file_path),
        )
        uploaded_uris.append(f"gs://{GCS_BUCKET}/{object_name}")

    emit_event(
        logger,
        event="gcs_upload_curated",
        status="completed",
        context=context,
        file_count=len(parquet_files),
        local_path=CURATED_LOCAL_PATH,
        bucket=GCS_BUCKET,
        gcs_prefix=CURATED_GCS_PREFIX,
    )
    return uploaded_uris


def read_sql_file(path: Path) -> str:
    return path.read_text(encoding="utf-8")


default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "on_retry_callback": task_retry_callback,
    "on_failure_callback": task_failure_callback,
}

with DAG(
    dag_id="us_retail_batch_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["us-retail", "batch", "spark", "gcp"],
    default_args=default_args,
    render_template_as_native_obj=True,
) as dag:
    start = PythonOperator(
        task_id="start",
        python_callable=log_pipeline_event,
        op_kwargs={"status": "started", "event": "pipeline_start"},
    )

    fetch_dataset = BashOperator(
        task_id="fetch_dataset",
        bash_command="bash /opt/project/scripts/download_kaggle_dataset.sh ",
    )
    upload_raw_to_gcs = PythonOperator(
        task_id="upload_raw_to_gcs",
        python_callable=upload_raw_file_to_gcs,
    )

    spark_transform = BashOperator(
        task_id="spark_transform",
        bash_command=(
            "python -m spark.jobs.transform_us_retail "
            f"--input-path {RAW_LOCAL_PATH} "
            f"--output-path {CURATED_LOCAL_PATH}"
        ),
    )

    upload_curated_to_gcs = PythonOperator(
        task_id="upload_curated_to_gcs",
        python_callable=upload_curated_dir_to_gcs,
    )

    load_to_bigquery = BigQueryInsertJobOperator(
        task_id="load_to_bigquery",
        configuration={
            "load": {
                "sourceUris": "{{ ti.xcom_pull(task_ids='upload_curated_to_gcs') }}",
                "destinationTable": {
                    "projectId": GCP_PROJECT_ID,
                    "datasetId": BQ_DATASET,
                    "tableId": RAW_TABLE_ID,
                },
                "sourceFormat": "PARQUET",
                "writeDisposition": WRITE_DISPOSITION,
                "createDisposition": "CREATE_IF_NEEDED",
                "autodetect": True,
            }
        },
        project_id=GCP_PROJECT_ID,
        location=BQ_LOCATION,
        gcp_conn_id=GCP_CONN_ID,
    )

    staging_tasks = []
    if STAGING_SQL_DIR.exists():
        for sql_file in sorted(STAGING_SQL_DIR.glob("*.sql")):
            task = BigQueryInsertJobOperator(
                task_id=f"staging_{sql_file.stem}",
                configuration={
                    "query": {
                        "query": read_sql_file(sql_file),
                        "useLegacySql": False,
                    }
                },
                params={
                    "project_id": GCP_PROJECT_ID,
                    "dataset": BQ_DATASET,
                    "raw_table": RAW_TABLE_ID,
                },
                project_id=GCP_PROJECT_ID,
                location=BQ_LOCATION,
                gcp_conn_id=GCP_CONN_ID,
            )
            staging_tasks.append(task)

    mart_tasks = []
    if MARTS_SQL_DIR.exists():
        for sql_file in sorted(MARTS_SQL_DIR.glob("*.sql")):
            task = BigQueryInsertJobOperator(
                task_id=f"mart_{sql_file.stem}",
                configuration={
                    "query": {
                        "query": read_sql_file(sql_file),
                        "useLegacySql": False,
                    }
                },
                params={
                    "project_id": GCP_PROJECT_ID,
                    "dataset": BQ_DATASET,
                    "raw_table": RAW_TABLE_ID,
                },
                project_id=GCP_PROJECT_ID,
                location=BQ_LOCATION,
                gcp_conn_id=GCP_CONN_ID,
            )
            mart_tasks.append(task)

    end = PythonOperator(
        task_id="end",
        python_callable=log_pipeline_event,
        op_kwargs={"status": "completed", "event": "pipeline_end"},
        trigger_rule="all_done",
    )

    start >> fetch_dataset >> upload_raw_to_gcs >> spark_transform >> upload_curated_to_gcs >> load_to_bigquery

    if staging_tasks:
        load_to_bigquery >> staging_tasks[0]
        for prev_task, next_task in zip(staging_tasks, staging_tasks[1:]):
            prev_task >> next_task
        if mart_tasks:
            staging_tasks[-1] >> mart_tasks[0]
    elif mart_tasks:
        load_to_bigquery >> mart_tasks[0]

    for prev_task, next_task in zip(mart_tasks, mart_tasks[1:]):
        prev_task >> next_task

    if mart_tasks:
        mart_tasks[-1] >> end
    elif staging_tasks:
        staging_tasks[-1] >> end
    else:
        load_to_bigquery >> end
