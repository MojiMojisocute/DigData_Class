import pytest
from pyspark.sql import SparkSession
from chispa.dataframe_comparer import assert_df_equality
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


def test_enrich_with_lookups_adds_names(spark):
    transactions = spark.createDataFrame(
        [("TXN001", "C1", "MR1", "80.00")],
        ["transaction_id", "category_id", "merchant_id", "amount"],
    )
    categories = spark.createDataFrame(
        [("C1", "Groceries", "Needs")],
        ["category_id", "category_name", "budget_type"],
    )
    merchants = spark.createDataFrame(
        [("MR1", "SuperMart", "Supermarket")],
        ["merchant_id", "merchant_name", "merchant_type"],
    )

    result = enrich_with_lookups(transactions, categories, merchants)
    row = result.collect()[0]

    assert row["category_name"] == "Groceries"
    assert row["budget_type"] == "Needs"
    assert row["merchant_name"] == "SuperMart"
    assert row["merchant_type"] == "Supermarket"


def test_enrich_with_lookups_orphan_merchant_id(spark):
    transactions = spark.createDataFrame(
        [("TXN001", "C1", "MR_UNKNOWN", "50.00")],
        ["transaction_id", "category_id", "merchant_id", "amount"],
    )
    categories = spark.createDataFrame(
        [("C1", "Transport", "Needs")],
        ["category_id", "category_name", "budget_type"],
    )
    merchants = spark.createDataFrame(
        [("MR1", "SuperMart", "Supermarket")],
        ["merchant_id", "merchant_name", "merchant_type"],
    )

    result = enrich_with_lookups(transactions, categories, merchants)

    assert result.count() == 1
    row = result.collect()[0]
    assert row["merchant_name"] is None
    assert row["merchant_type"] is None
