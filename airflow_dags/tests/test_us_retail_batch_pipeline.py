from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from airflow.models import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator


DAG_FILE = Path(__file__).resolve().parents[1] / "dags" / "us_retail_batch_pipeline.py"


def load_dag_module():
    spec = importlib.util.spec_from_file_location("us_retail_batch_pipeline", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    assert spec is not None
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def dag_module():
    return load_dag_module()


@pytest.fixture(scope="module")
def dag(dag_module) -> DAG:
    return dag_module.dag


def test_dag_loaded(dag: DAG) -> None:
    assert dag is not None
    assert dag.dag_id == "us_retail_batch_pipeline"


def test_dag_schedule_and_defaults(dag: DAG) -> None:
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert dag.default_args["retries"] == 3
    assert dag.default_args["owner"] == "data-engineering"


def test_core_tasks_exist(dag: DAG) -> None:
    expected_task_ids = {
        "start",
        "fetch_dataset",
        "upload_raw_to_gcs",
        "spark_transform",
        "upload_curated_to_gcs",
        "load_to_bigquery",
        "end",
    }

    actual_task_ids = {task.task_id for task in dag.tasks}
    missing = expected_task_ids - actual_task_ids
    assert not missing, f"Missing expected tasks: {missing}"


def test_fetch_dataset_is_bash_operator_and_uses_kaggle_script(dag: DAG) -> None:
    task = dag.get_task("fetch_dataset")
    assert isinstance(task, BashOperator)
    assert "download_kaggle_dataset.sh" in task.bash_command
    assert task.bash_command == "bash /opt/project/scripts/download_kaggle_dataset.sh"


def test_spark_transform_is_bash_operator(dag: DAG) -> None:
    task = dag.get_task("spark_transform")
    assert isinstance(task, BashOperator)
    assert "python -m spark.jobs.transform_us_retail" in task.bash_command
    assert "--input-path" in task.bash_command
    assert "--output-path" in task.bash_command


def test_core_task_dependencies(dag: DAG) -> None:
    assert dag.get_task("start").downstream_task_ids == {"fetch_dataset"}
    assert dag.get_task("fetch_dataset").downstream_task_ids == {"upload_raw_to_gcs"}
    assert dag.get_task("upload_raw_to_gcs").downstream_task_ids == {"spark_transform"}
    assert dag.get_task("spark_transform").downstream_task_ids == {"upload_curated_to_gcs"}
    assert dag.get_task("upload_curated_to_gcs").downstream_task_ids == {"load_to_bigquery"}


def test_load_to_bigquery_operator_and_config(dag: DAG) -> None:
    task = dag.get_task("load_to_bigquery")
    assert isinstance(task, BigQueryInsertJobOperator)

    load_cfg = task.configuration["load"]
    assert load_cfg["sourceFormat"] == "PARQUET"
    assert load_cfg["writeDisposition"] == "WRITE_TRUNCATE"
    assert load_cfg["createDisposition"] == "CREATE_IF_NEEDED"
    assert load_cfg["autodetect"] is True

    source_uris = load_cfg["sourceUris"]
    assert len(source_uris) == 1
    assert "order_year=*/order_month=*/*.parquet" in source_uris[0]

    destination = load_cfg["destinationTable"]
    assert destination["datasetId"] == "us_retail"
    assert destination["tableId"] == "raw_orders"


def test_dynamic_sql_tasks_exist_if_sql_files_present(dag: DAG) -> None:
    task_ids = {task.task_id for task in dag.tasks}

    assert "staging_create_stg_orders" in task_ids
    assert "mart_create_mart_category_performance" in task_ids
    assert "mart_create_mart_daily_sales" in task_ids


def test_dynamic_sql_task_order(dag: DAG) -> None:
    load_task = dag.get_task("load_to_bigquery")
    assert "staging_create_stg_orders" in load_task.downstream_task_ids

    staging_task = dag.get_task("staging_create_stg_orders")
    staging_downstream = staging_task.downstream_task_ids

    assert (
        {"mart_create_mart_category_performance", "mart_create_mart_daily_sales"} & staging_downstream
    ) or ("end" in staging_downstream)


def test_end_task_trigger_rule(dag: DAG) -> None:
    end_task = dag.get_task("end")
    assert end_task.trigger_rule == "all_done"


def test_all_bigquery_sql_tasks_use_standard_sql(dag: DAG) -> None:
    for task in dag.tasks:
        if isinstance(task, BigQueryInsertJobOperator) and "query" in task.configuration:
            assert task.configuration["query"]["useLegacySql"] is False


def test_all_bigquery_sql_tasks_receive_jinja_params(dag: DAG) -> None:
    for task in dag.tasks:
        if isinstance(task, BigQueryInsertJobOperator) and "query" in task.configuration:
            assert task.params["project_id"] == "your-gcp-project"
            assert task.params["dataset"] == "us_retail"
            assert task.params["raw_table"] == "raw_orders"