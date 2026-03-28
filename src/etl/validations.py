from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def filter_valid_transactions(df: DataFrame) -> DataFrame:
    """Filter out invalid transactions.

    Rules:
        - Remove rows where amount is null or empty
        - Remove rows where date is outside 2016-01-01 to 2025-12-31
        - Keep negative amounts
    """
    parsed_date = F.to_date(F.col("date"), "yyyy-MM-dd")
    min_valid_date = F.lit("2016-01-01").cast("date")
    max_valid_date = F.lit("2025-12-31").cast("date")

    return (
        df.filter(F.col("amount").isNotNull())
        .filter(F.trim(F.col("amount").cast("string")) != "")
        .filter(parsed_date.isNotNull())
        .filter(parsed_date.between(min_valid_date, max_valid_date))
    )