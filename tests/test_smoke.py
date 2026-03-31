from pathlib import Path


def test_project_structure() -> None:
    root = Path(__file__).resolve().parents[1]

    # Core folders exist
    assert (root / "spark").exists()
    assert (root / "airflow").exists()
    assert (root / "sql").exists()
    assert (root / "scripts").exists()


def test_sql_files_exist() -> None:
    root = Path(__file__).resolve().parents[1]

    assert (root / "sql" / "staging" / "create_stg_orders.sql").exists()
    assert (root / "sql" / "marts" / "create_mart_daily_sales.sql").exists()
    assert (root / "sql" / "marts" / "create_mart_category_performance.sql").exists()


def test_spark_job_exists() -> None:
    root = Path(__file__).resolve().parents[1]

    assert (root / "spark" / "jobs" / "transform_us_retail.py").exists()


def test_dag_file_exists() -> None:
    root = Path(__file__).resolve().parents[1]

    assert (root / "airflow" / "dags" / "us_retail_batch_pipeline.py").exists()