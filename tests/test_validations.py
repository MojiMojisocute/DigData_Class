import pytest
from pyspark.sql import SparkSession
from chispa.dataframe_comparer import assert_df_equality
from src.etl.validations import filter_valid_transactions


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[*]").appName("Testing").getOrCreate()


COLUMNS = [
    "transaction_id", "date", "member_id", "item_name",
    "category_id", "merchant_id", "amount", "payment_method",
]


def test_filter_removes_null_amounts(spark):
    input_df = spark.createDataFrame(
        [
            ("TXN001", "2021-03-01", "M1", "Coffee", "C1", "MR1", None,    "card"),
            ("TXN002", "2021-03-02", "M1", "Tea",    "C1", "MR1", "8.50",  "card"),
        ],
        COLUMNS,
    )
    expected_df = spark.createDataFrame(
        [("TXN002", "2021-03-02", "M1", "Tea", "C1", "MR1", "8.50", "card")],
        COLUMNS,
    )

    result = filter_valid_transactions(input_df)
    assert_df_equality(result, expected_df, ignore_nullable=True)


def test_filter_removes_out_of_range_dates(spark):
    input_df = spark.createDataFrame(
        [
            ("TXN001", "2010-05-15", "M1", "Old buy", "C1", "MR1", "20.00", "cash"),
            ("TXN002", "2020-08-10", "M1", "Valid",   "C1", "MR1", "20.00", "cash"),
        ],
        COLUMNS,
    )
    expected_df = spark.createDataFrame(
        [("TXN002", "2020-08-10", "M1", "Valid", "C1", "MR1", "20.00", "cash")],
        COLUMNS,
    )

    result = filter_valid_transactions(input_df)
    assert_df_equality(result, expected_df, ignore_nullable=True)


def test_filter_keeps_negative_amounts(spark):
    input_df = spark.createDataFrame(
        [
            ("TXN001", "2022-06-15", "M2", "Refund", "C2", "MR2", "-25.00", "card"),
            ("TXN002", "2022-06-16", "M2", "Shoes",  "C2", "MR2", "75.00",  "card"),
        ],
        COLUMNS,
    )

    result = filter_valid_transactions(input_df)
    assert result.count() == 2
