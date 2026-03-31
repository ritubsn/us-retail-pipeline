from __future__ import annotations

import argparse
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

from common.logging_utils import LogContext, configure_json_logger, emit_event

DATE_COLUMNS = ["order_date", "ship_date"]
DOUBLE_COLUMNS = ["sales", "discount", "profit"]
INT_COLUMNS = ["quantity"]

REQUIRED_COLUMNS = [
    "order_id",
    "order_date",
    "ship_date",
    "sales",
    "quantity",
    "discount",
    "profit",
    "category",
    "sub_category",
    "region",
    "state",
]

COLUMN_MAP = {
    "row id": "row_id",
    "order id": "order_id",
    "order date": "order_date",
    "ship date": "ship_date",
    "ship mode": "ship_mode",
    "customer id": "customer_id",
    "customer name": "customer_name",
    "segment": "segment",
    "country": "country",
    "city": "city",
    "state": "state",
    "postal code": "postal_code",
    "region": "region",
    "product id": "product_id",
    "category": "category",
    "sub-category": "sub_category",
    "product name": "product_name",
    "sales": "sales",
    "quantity": "quantity",
    "discount": "discount",
    "profit": "profit",
}


def get_spark(app_name: str = "us-retail-transform") -> SparkSession:
    spark_master = os.getenv("SPARK_MASTER_URL", "local[*]")
    return (
        SparkSession.builder.appName(app_name)
        .master(spark_master)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def normalize_column_name(name: str) -> str:
    return COLUMN_MAP.get(name.strip().lower(), name.strip().lower().replace(" ", "_"))


def normalize_columns(df: DataFrame) -> DataFrame:
    for old_name in df.columns:
        df = df.withColumnRenamed(old_name, normalize_column_name(old_name))
    return df


def validate_required_columns(df: DataFrame) -> None:
    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns after normalization: {missing}")


def cast_columns(df: DataFrame) -> DataFrame:
    for column in DATE_COLUMNS:
        if column in df.columns:
            raw = F.trim(F.col(column).cast("string"))
            # Support both ISO dates from current CSV (yyyy-MM-dd)
            # and common Kaggle variants (M/d/yyyy).
            df = df.withColumn(
                column,
                F.coalesce(
                    F.to_date(raw, "yyyy-MM-dd"),
                    F.to_date(raw, "M/d/yyyy"),
                ),
            )

    for column in DOUBLE_COLUMNS:
        if column in df.columns:
            df = df.withColumn(column, F.col(column).cast(DoubleType()))

    for column in INT_COLUMNS:
        if column in df.columns:
            df = df.withColumn(column, F.col(column).cast(IntegerType()))

    return df


def add_derived_columns(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("shipping_days", F.datediff(F.col("ship_date"), F.col("order_date")))
        .withColumn("order_year", F.year(F.col("order_date")))
        .withColumn("order_month", F.month(F.col("order_date")))
        .withColumn(
            "profit_margin",
            F.when(F.col("sales") > 0, F.col("profit") / F.col("sales")).otherwise(F.lit(None)),
        )
    )


def transform(df: DataFrame) -> DataFrame:
    df = normalize_columns(df)
    validate_required_columns(df)
    df = cast_columns(df)
    df = df.dropDuplicates()
    df = add_derived_columns(df)
    return df


def run(input_path: str, output_path: str) -> None:
    logger = configure_json_logger("spark_transform")
    context = LogContext(
        pipeline="us_retail_batch_pipeline",
        component="spark",
        task="spark_transform",
        extra={"input_path": input_path, "output_path": output_path},
    )

    spark = get_spark()

    try:
        emit_event(logger, event="spark_read", status="started", context=context)

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(input_path)
        )

        source_rows = df.count()

        emit_event(
            logger,
            event="spark_read",
            status="completed",
            context=context,
            row_count=source_rows,
            columns=df.columns,
        )

        transformed = transform(df).cache()
        transformed_rows = transformed.count()

        null_order_ids = (
            transformed.filter(F.col("order_id").isNull()).count()
            if "order_id" in transformed.columns
            else None
        )
        null_order_dates = (
            transformed.filter(F.col("order_date").isNull()).count()
            if "order_date" in transformed.columns
            else None
        )
        negative_shipping_days = (
            transformed.filter(F.col("shipping_days") < 0).count()
            if "shipping_days" in transformed.columns
            else None
        )

        emit_event(
            logger,
            event="spark_transform",
            status="completed",
            context=context,
            row_count=transformed_rows,
            null_order_ids=null_order_ids,
            null_order_dates=null_order_dates,
            negative_shipping_days=negative_shipping_days,
        )

        (
            transformed.write
            .mode("overwrite")
            .option("compression", "snappy")
            .partitionBy("order_year", "order_month")
            .parquet(output_path)
        )

        emit_event(
            logger,
            event="spark_write",
            status="completed",
            context=context,
            row_count=transformed_rows,
            output_path=output_path,
            partitioned_by=["order_year", "order_month"],
        )

    except Exception as exc:
        emit_event(
            logger,
            event="spark_transform",
            status="failed",
            severity="ERROR",
            context=context,
            error=str(exc),
        )
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-path", required=True)
    parser.add_argument("--output-path", required=True)
    args = parser.parse_args()

    Path(args.output_path).parent.mkdir(parents=True, exist_ok=True)
    run(args.input_path, args.output_path)
