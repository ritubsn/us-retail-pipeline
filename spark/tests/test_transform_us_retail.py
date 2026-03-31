import pytest
from pyspark.sql import SparkSession

from spark.jobs.transform_us_retail import transform


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield session
    session.stop()


def test_transform_adds_expected_columns(spark: SparkSession) -> None:
    rows = [
        {
            "Row ID": "1",
            "Order ID": "CA-2016-152156",
            "Order Date": "11/8/2016",
            "Ship Date": "11/11/2016",
            "Sales": "261.96",
            "Quantity": "2",
            "Discount": "0",
            "Profit": "41.9136",
            "Category": "Furniture",
            "Sub-Category": "Bookcases",
            "Region": "South",
            "State": "Kentucky",
        }
    ]

    df = spark.createDataFrame(rows)
    result = transform(df)
    row = result.collect()[0]

    assert "shipping_days" in result.columns
    assert "order_year" in result.columns
    assert "order_month" in result.columns
    assert "profit_margin" in result.columns

    assert row.shipping_days == 3
    assert row.order_year == 2016
    assert row.order_month == 11
    assert row.quantity == 2
    assert abs(row.sales - 261.96) < 1e-9
    assert abs(row.discount - 0.0) < 1e-9
    assert abs(row.profit - 41.9136) < 1e-9
    assert abs(row.profit_margin - (41.9136 / 261.96)) < 1e-9