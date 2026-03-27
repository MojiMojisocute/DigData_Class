from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim, to_date


def filter_valid_transactions(df: DataFrame) -> DataFrame:
    parsed_date = to_date(col("date"), "yyyy-MM-dd")
    amount_double = col("amount").cast("double")

    return df.filter(
        (col("amount").isNotNull()) &
        (trim(col("amount")) != "") &
        (amount_double.isNotNull()) &
        (parsed_date.isNotNull()) &
        (parsed_date.between("2016-01-01", "2025-12-31"))
    )