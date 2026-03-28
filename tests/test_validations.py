import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession

from src.etl.validations import filter_valid_transactions


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[*]").appName("Testing").getOrCreate()


def test_filter_valid_transactions_removes_null_amounts(spark):
    input_data = [
        ("T1", "2018-01-01", "M1", "Item 1", "C1", "MER1", 25.0, "card"),
        ("T2", "2018-01-02", "M2", "Item 2", "C2", "MER2", None, "cash"),
    ]
    input_df = spark.createDataFrame(
        input_data,
        [
            "transaction_id",
            "date",
            "member_id",
            "item_name",
            "category_id",
            "merchant_id",
            "amount",
            "payment_method",
        ],
    )

    expected_data = [
        ("T1", "2018-01-01", "M1", "Item 1", "C1", "MER1", 25.0, "card"),
    ]
    expected_df = spark.createDataFrame(expected_data, input_df.columns)

    result_df = filter_valid_transactions(input_df)
    assert_df_equality(result_df, expected_df, ignore_nullable=True)


def test_filter_valid_transactions_removes_out_of_range_dates(spark):
    input_data = [
        ("T1", "2010-05-15", "M1", "Item 1", "C1", "MER1", 25.0, "card"),
        ("T2", "2020-05-15", "M2", "Item 2", "C2", "MER2", 50.0, "cash"),
    ]
    input_df = spark.createDataFrame(
        input_data,
        [
            "transaction_id",
            "date",
            "member_id",
            "item_name",
            "category_id",
            "merchant_id",
            "amount",
            "payment_method",
        ],
    )

    expected_data = [
        ("T2", "2020-05-15", "M2", "Item 2", "C2", "MER2", 50.0, "cash"),
    ]
    expected_df = spark.createDataFrame(expected_data, input_df.columns)

    result_df = filter_valid_transactions(input_df)
    assert_df_equality(result_df, expected_df, ignore_nullable=True)


def test_filter_valid_transactions_keeps_refunds(spark):
    input_data = [
        ("T1", "2020-05-15", "M1", "Refund", "C1", "MER1", -25.0, "card"),
    ]
    input_df = spark.createDataFrame(
        input_data,
        [
            "transaction_id",
            "date",
            "member_id",
            "item_name",
            "category_id",
            "merchant_id",
            "amount",
            "payment_method",
        ],
    )

    expected_df = spark.createDataFrame(input_data, input_df.columns)

    result_df = filter_valid_transactions(input_df)
    assert_df_equality(result_df, expected_df, ignore_nullable=True)