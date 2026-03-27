from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.etl.schemas import transaction_schema, category_schema, merchant_schema
from src.etl.validations import filter_valid_transactions
from src.etl.transformations import categorize_spending, enrich_with_lookups

DATA_DIR   = "data"
OUTPUT_DIR = "output"

RAW_DIR       = f"{OUTPUT_DIR}/raw"
STAGED_DIR    = f"{OUTPUT_DIR}/staged"
ANALYTICS_DIR = f"{OUTPUT_DIR}/analytics"

def write_parquet(df: DataFrame, path: str) -> None:
    df.write.mode("overwrite").parquet(path)
    print(f"  ✓ Written → {path}")

def read_source_data(spark: SparkSession) -> tuple[DataFrame, DataFrame, DataFrame]:
    transactions = spark.read.csv(
        f"{DATA_DIR}/transactions.csv",
        schema=transaction_schema,
        header=True,
    )
    categories = spark.read.csv(
        f"{DATA_DIR}/categories.csv",
        schema=category_schema,
        header=True,
    )
    merchants = spark.read.csv(
        f"{DATA_DIR}/merchants.csv",
        schema=merchant_schema,
        header=True,
    )
    return transactions, categories, merchants


def explore_data(df_txn: DataFrame, df_cat: DataFrame, df_mer: DataFrame) -> None:
    print("\n── Part 1: Data Exploration ─────────────────────────────────────")

    total = df_txn.count()
    print(f"  Total transactions       : {total:,}")

    members   = df_txn.select("member_id").distinct().count()
    merchants = df_txn.select("merchant_id").distinct().count()
    cats      = df_txn.select("category_id").distinct().count()
    print(f"  Unique members           : {members}")
    print(f"  Unique merchants (txn)   : {merchants}")
    print(f"  Unique categories (txn)  : {cats}")

    null_or_empty = df_txn.filter(
        F.col("amount").isNull() | (F.trim(F.col("amount")) == "")
    ).count()
    print(f"  Null/empty amount rows   : {null_or_empty:,}")

    date_range = df_txn.filter(F.col("date").isNotNull()).agg(
        F.min("date").alias("min_date"),
        F.max("date").alias("max_date"),
    ).collect()[0]
    print(f"  Date range               : {date_range['min_date']} → {date_range['max_date']}")
    print()

def write_raw_layer(
    df_txn: DataFrame,
    df_cat: DataFrame,
    df_mer: DataFrame,
) -> None:
    print("\n── Raw Layer ────────────────────────────────────────────────────")
    write_parquet(df_txn, f"{RAW_DIR}/transactions")
    write_parquet(df_cat, f"{RAW_DIR}/categories")
    write_parquet(df_mer, f"{RAW_DIR}/merchants")


def write_staged_layer(df_txn: DataFrame) -> DataFrame:
    print("\n── Staged Layer ─────────────────────────────────────────────────")
    staged = filter_valid_transactions(df_txn)
    write_parquet(staged, f"{STAGED_DIR}/transactions")
    print(f"  Rows after validation    : {staged.count():,}")
    return staged

def write_analytics_layer(
    staged: DataFrame,
    df_cat: DataFrame,
    df_mer: DataFrame,
) -> None:
    print("\n── Analytics Layer ──────────────────────────────────────────────")

    enriched = enrich_with_lookups(staged, df_cat, df_mer)
    enriched = categorize_spending(enriched)
    enriched = enriched.withColumn("amount", F.col("amount").cast("double"))

    write_parquet(enriched, f"{ANALYTICS_DIR}/enriched_transactions")

    orphans = enriched.filter(F.col("merchant_name").isNull()).count()
    print(f"  Orphan merchant_id rows  : {orphans:,}")

    enriched = enriched.withColumn("year", F.year(F.to_date("date", "yyyy-MM-dd")))
    enriched = enriched.withColumn("year_month", F.date_format(F.to_date("date", "yyyy-MM-dd"), "yyyy-MM"))
    monthly_by_category = (

        enriched
        .groupBy("year_month", "category_name")
        .agg(F.round(F.sum("amount"), 2).alias("total_amount"))
        .orderBy("year_month", "category_name")
    )
    write_parquet(monthly_by_category, f"{ANALYTICS_DIR}/monthly_by_category")

    yearly_by_member = (
        enriched
        .groupBy("year", "member_id")
        .agg(F.round(F.sum("amount"), 2).alias("total_amount"))
        .orderBy("year", "member_id")
    )
    write_parquet(yearly_by_member, f"{ANALYTICS_DIR}/yearly_by_member")

    window_year = Window.partitionBy("year").orderBy(F.desc("total_revenue"))
    top_merchants = (
        enriched
        .filter(F.col("merchant_name").isNotNull())
        .groupBy("year", "merchant_name")
        .agg(F.round(F.sum("amount"), 2).alias("total_revenue"))
        .withColumn("rank", F.rank().over(window_year))
        .filter(F.col("rank") <= 10)
        .orderBy("year", "rank")
    )
    write_parquet(top_merchants, f"{ANALYTICS_DIR}/top_merchants_by_year")

    avg_by_year = (
        enriched
        .groupBy("year")
        .agg(F.round(F.avg("amount"), 2).alias("avg_amount"))
        .orderBy("year")
    )
    write_parquet(avg_by_year, f"{ANALYTICS_DIR}/avg_amount_by_year")

    print("\n  Average transaction amount per year:")
    avg_by_year.show(15, truncate=False)

def print_report_data(spark: SparkSession) -> None:
    enriched_df = spark.read.parquet(f"{ANALYTICS_DIR}/enriched_transactions")
    enriched_df = enriched_df.withColumn("year", F.year(F.to_date("date", "yyyy-MM-dd")))

    print("\n── Top 5 Categories by Total Spending ───────────────────────────")
    spark.read.parquet(f"{ANALYTICS_DIR}/monthly_by_category") \
        .groupBy("category_name") \
        .agg(F.round(F.sum("total_amount"), 2).alias("total")) \
        .orderBy("total", ascending=False) \
        .show(5, truncate=False)

    print("\n── Category Growth 2016 vs 2025 ─────────────────────────────────")
    cat_df = spark.read.parquet(f"{ANALYTICS_DIR}/monthly_by_category") \
        .withColumn("year", F.substring("year_month", 1, 4))
    cat_df.filter(F.col("year").isin("2016", "2025")) \
        .groupBy("category_name", "year") \
        .agg(F.round(F.sum("total_amount"), 2).alias("total")) \
        .groupBy("category_name") \
        .pivot("year", ["2016", "2025"]) \
        .agg(F.first("total")) \
        .withColumn("growth_%", F.round(((F.col("2025") - F.col("2016")) / F.col("2016")) * 100, 2)) \
        .orderBy("growth_%", ascending=False) \
        .show(5, truncate=False)

    print("\n── Spending by Member (All Years) ───────────────────────────────")
    spark.read.parquet(f"{ANALYTICS_DIR}/yearly_by_member") \
        .groupBy("member_id") \
        .agg(F.round(F.sum("total_amount"), 2).alias("total")) \
        .orderBy("total", ascending=False) \
        .show(truncate=False)

    print("\n── Top Category per Member ──────────────────────────────────────")
    enriched_df.groupBy("member_id", "category_name") \
        .agg(F.round(F.sum("amount"), 2).alias("total")) \
        .orderBy("member_id", F.desc("total")) \
        .show(20, truncate=False)

    print("\n── Spending Tier Distribution ───────────────────────────────────")
    total_count = enriched_df.count()
    enriched_df.groupBy("spending_tier") \
        .count() \
        .withColumn("percentage_%", F.round((F.col("count") / total_count) * 100, 2)) \
        .orderBy("percentage_%", ascending=False) \
        .show(truncate=False)

    print("\n── Spending Tier by Year ────────────────────────────────────────")
    enriched_df.groupBy("year", "spending_tier") \
        .count() \
        .orderBy("year", "spending_tier") \
        .show(50, truncate=False)

    print("\n── Needs vs Wants (Budget Type) ─────────────────────────────────")
    total_spend = enriched_df.agg(F.sum("amount")).collect()[0][0]
    enriched_df.groupBy("budget_type") \
        .agg(F.round(F.sum("amount"), 2).alias("total_spending")) \
        .withColumn("percentage_%", F.round((F.col("total_spending") / total_spend) * 100, 2)) \
        .orderBy("percentage_%", ascending=False) \
        .show(truncate=False)

def main() -> None:
    spark = (
        SparkSession.builder
        .appName("PersonalAccountingPipeline")
        .master("local[*]")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    df_txn, df_cat, df_mer = read_source_data(spark)

    explore_data(df_txn, df_cat, df_mer)
    write_raw_layer(df_txn, df_cat, df_mer)

    staged = write_staged_layer(df_txn)
    write_analytics_layer(staged, df_cat, df_mer)
    print_report_data(spark)

    print("\n Pipeline complete.\n")
    spark.stop()


if __name__ == "__main__":
    main()