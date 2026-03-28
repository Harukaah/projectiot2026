from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def categorize_spending(df: DataFrame) -> DataFrame:
    """Add a spending_tier column based on the transaction amount.

    Tiers:
        - "micro"  if amount < 10
        - "small"  if 10 <= amount < 50
        - "medium" if 50 <= amount < 200
        - "large"  if amount >= 200

    For negative amounts (refunds), categorize by absolute value.
    """
    abs_amount = F.abs(F.col("amount"))

    return df.withColumn(
        "spending_tier",
        F.when(abs_amount < 10, F.lit("micro"))
        .when((abs_amount >= 10) & (abs_amount < 50), F.lit("small"))
        .when((abs_amount >= 50) & (abs_amount < 200), F.lit("medium"))
        .otherwise(F.lit("large")),
    )


def enrich_with_lookups(
    df: DataFrame, df_categories: DataFrame, df_merchants: DataFrame
) -> DataFrame:
    """Join transactions with category and merchant lookup tables.

    - Left join on category_id to add: category_name, budget_type
    - Left join on merchant_id to add: merchant_name, merchant_type
    - All transactions must be kept
    """
    categories_lookup = df_categories.select(
        "category_id", "category_name", "budget_type"
    )
    merchants_lookup = df_merchants.select(
        "merchant_id", "merchant_name", "merchant_type"
    )

    return (
        df.join(categories_lookup, on="category_id", how="left")
        .join(merchants_lookup, on="merchant_id", how="left")
    )