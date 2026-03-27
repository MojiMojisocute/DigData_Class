from pyspark.sql import DataFrame
from pyspark.sql.functions import when, abs, col


def categorize_spending(df: DataFrame) -> DataFrame:
    abs_amount = abs(col("amount").cast("double"))

    spending_tier = (
        when(abs_amount < 10, "micro")
        .when((abs_amount >= 10) & (abs_amount < 50), "small")
        .when((abs_amount >= 50) & (abs_amount < 200), "medium")
        .otherwise("large")
    )

    return df.withColumn("spending_tier", spending_tier)


def enrich_with_lookups(
    df: DataFrame, df_categories: DataFrame, df_merchants: DataFrame
) -> DataFrame:
    categories_lookup = df_categories.select(
        "category_id", "category_name", "budget_type"
    )

    merchants_lookup = df_merchants.select(
        "merchant_id", "merchant_name", "merchant_type"
    )

    return (
        df
        .join(categories_lookup, on="category_id", how="left")
        .join(merchants_lookup, on="merchant_id", how="left")
    )