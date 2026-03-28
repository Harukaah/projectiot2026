import pytest
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import SparkSession

from src.etl.transformations import categorize_spending, enrich_with_lookups


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[*]").appName("Testing").getOrCreate()


def test_categorize_spending_basic(spark):
    input_data = [(5.0,), (25.0,), (100.0,), (500.0,)]
    input_df = spark.createDataFrame(input_data, ["amount"])

    expected_data = [
        (5.0, "micro"),
        (25.0, "small"),
        (100.0, "medium"),
        (500.0, "large"),
    ]
    expected_df = spark.createDataFrame(expected_data, ["amount", "spending_tier"])

    result_df = categorize_spending(input_df)
    assert_df_equality(result_df, expected_df, ignore_nullable=True)


def test_categorize_spending_negative_amounts(spark):
    input_data = [(-5.0,), (-25.0,), (-100.0,), (-500.0,)]
    input_df = spark.createDataFrame(input_data, ["amount"])

    expected_data = [
        (-5.0, "micro"),
        (-25.0, "small"),
        (-100.0, "medium"),
        (-500.0, "large"),
    ]
    expected_df = spark.createDataFrame(expected_data, ["amount", "spending_tier"])

    result_df = categorize_spending(input_df)
    assert_df_equality(result_df, expected_df, ignore_nullable=True)


def test_categorize_spending_boundary_values(spark):
    input_data = [(10.0,), (50.0,), (200.0,)]
    input_df = spark.createDataFrame(input_data, ["amount"])

    expected_data = [
        (10.0, "small"),
        (50.0, "medium"),
        (200.0, "large"),
    ]
    expected_df = spark.createDataFrame(expected_data, ["amount", "spending_tier"])

    result_df = categorize_spending(input_df)
    assert_df_equality(result_df, expected_df, ignore_nullable=True)


def test_enrich_with_lookups_basic(spark):
    transactions_data = [
        ("T1", "C1", "M1", 25.0),
    ]
    transactions_df = spark.createDataFrame(
        transactions_data, ["transaction_id", "category_id", "merchant_id", "amount"]
    )

    categories_data = [
        ("C1", "Groceries", "Needs"),
    ]
    categories_df = spark.createDataFrame(
        categories_data, ["category_id", "category_name", "budget_type"]
    )

    merchants_data = [
        ("M1", "Tesco", "Retail"),
    ]
    merchants_df = spark.createDataFrame(
        merchants_data, ["merchant_id", "merchant_name", "merchant_type"]
    )

    result_df = enrich_with_lookups(
        transactions_df, categories_df, merchants_df
    ).select(
        "transaction_id",
        "category_id",
        "merchant_id",
        "amount",
        "category_name",
        "budget_type",
        "merchant_name",
        "merchant_type",
    )

    expected_data = [
        ("T1", "C1", "M1", 25.0, "Groceries", "Needs", "Tesco", "Retail"),
    ]
    expected_df = spark.createDataFrame(
        expected_data,
        [
            "transaction_id",
            "category_id",
            "merchant_id",
            "amount",
            "category_name",
            "budget_type",
            "merchant_name",
            "merchant_type",
        ],
    )

    assert_df_equality(result_df, expected_df, ignore_nullable=True)


def test_enrich_with_lookups_orphan_merchant_ids(spark):
    from pyspark.sql.types import (
        StructType,
        StructField,
        StringType,
        DoubleType,
    )

    transactions_data = [
        ("T1", "C1", "M999", 25.0),
    ]
    transactions_df = spark.createDataFrame(
        transactions_data, ["transaction_id", "category_id", "merchant_id", "amount"]
    )

    categories_data = [
        ("C1", "Groceries", "Needs"),
    ]
    categories_df = spark.createDataFrame(
        categories_data, ["category_id", "category_name", "budget_type"]
    )

    merchants_data = [
        ("M1", "Tesco", "Retail"),
    ]
    merchants_df = spark.createDataFrame(
        merchants_data, ["merchant_id", "merchant_name", "merchant_type"]
    )

    result_df = enrich_with_lookups(
        transactions_df, categories_df, merchants_df
    ).select(
        "transaction_id",
        "category_id",
        "merchant_id",
        "amount",
        "category_name",
        "budget_type",
        "merchant_name",
        "merchant_type",
    )

    expected_data = [
        ("T1", "C1", "M999", 25.0, "Groceries", "Needs", None, None),
    ]

    expected_schema = StructType(
        [
            StructField("transaction_id", StringType(), True),
            StructField("category_id", StringType(), True),
            StructField("merchant_id", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("category_name", StringType(), True),
            StructField("budget_type", StringType(), True),
            StructField("merchant_name", StringType(), True),
            StructField("merchant_type", StringType(), True),
        ]
    )

    expected_df = spark.createDataFrame(expected_data, expected_schema)

    assert_df_equality(result_df, expected_df, ignore_nullable=True)