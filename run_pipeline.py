from pathlib import Path
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from src.etl.schemas import category_schema, merchant_schema, transaction_schema
from src.etl.transformations import categorize_spending, enrich_with_lookups
from src.etl.validations import filter_valid_transactions


def build_spark() -> SparkSession:
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

    return (
        SparkSession.builder
        .appName("personal-accounting-pipeline")
        .master("local[4]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "8")
        .getOrCreate()
    )


def read_input_data(spark: SparkSession, data_dir: Path):
    transactions_df = (
        spark.read.option("header", True)
        .schema(transaction_schema)
        .csv(str(data_dir / "transactions.csv"))
    )

    categories_df = (
        spark.read.option("header", True)
        .schema(category_schema)
        .csv(str(data_dir / "categories.csv"))
    )

    merchants_df = (
        spark.read.option("header", True)
        .schema(merchant_schema)
        .csv(str(data_dir / "merchants.csv"))
    )

    return transactions_df, categories_df, merchants_df


def write_raw_layer(transactions_df, categories_df, merchants_df, output_dir: Path):
    raw_dir = output_dir / "raw"

    transactions_df.write.mode("overwrite").parquet(str(raw_dir / "transactions"))
    categories_df.write.mode("overwrite").parquet(str(raw_dir / "categories"))
    merchants_df.write.mode("overwrite").parquet(str(raw_dir / "merchants"))


def write_staged_layer(transactions_df, output_dir: Path):
    staged_transactions_df = filter_valid_transactions(transactions_df)

    staged_dir = output_dir / "staged" / "transactions"
    staged_transactions_df.write.mode("overwrite").parquet(str(staged_dir))

    return staged_transactions_df


def build_analytics(enriched_df):
    dated_df = enriched_df.withColumn("txn_date", F.to_date("date", "yyyy-MM-dd"))
    dated_df = dated_df.withColumn("year", F.year("txn_date"))
    dated_df = dated_df.withColumn("year_month", F.date_format("txn_date", "yyyy-MM"))

    monthly_by_category_df = (
        dated_df.groupBy("year_month", "category_name")
        .agg(F.sum("amount").alias("total_amount"))
        .orderBy("year_month", "category_name")
    )

    yearly_by_member_df = (
        dated_df.groupBy("year", "member_id")
        .agg(F.sum("amount").alias("total_amount"))
        .orderBy("year", "member_id")
    )

    merchant_totals_df = (
        dated_df.groupBy("year", "merchant_id", "merchant_name")
        .agg(F.sum("amount").alias("total_amount"))
    )

    merchant_rank_window = Window.partitionBy("year").orderBy(F.desc("total_amount"))

    top_merchants_by_year_df = (
        merchant_totals_df.withColumn(
            "merchant_rank", F.row_number().over(merchant_rank_window)
        )
        .filter(F.col("merchant_rank") <= 10)
        .orderBy("year", "merchant_rank")
    )

    avg_amount_by_year_df = (
        dated_df.groupBy("year")
        .agg(F.avg("amount").alias("avg_amount"))
        .orderBy("year")
    )

    return (
        monthly_by_category_df,
        yearly_by_member_df,
        top_merchants_by_year_df,
        avg_amount_by_year_df,
    )


def write_analytics_layer(
    enriched_df,
    monthly_by_category_df,
    yearly_by_member_df,
    top_merchants_by_year_df,
    avg_amount_by_year_df,
    output_dir: Path,
):
    analytics_dir = output_dir / "analytics"

    enriched_df.write.mode("overwrite").parquet(
        str(analytics_dir / "enriched_transactions")
    )
    monthly_by_category_df.write.mode("overwrite").parquet(
        str(analytics_dir / "monthly_by_category")
    )
    yearly_by_member_df.write.mode("overwrite").parquet(
        str(analytics_dir / "yearly_by_member")
    )
    top_merchants_by_year_df.write.mode("overwrite").parquet(
        str(analytics_dir / "top_merchants_by_year")
    )
    avg_amount_by_year_df.write.mode("overwrite").parquet(
        str(analytics_dir / "avg_amount_by_year")
    )


def print_report_answers(
    transactions_df,
    staged_transactions_df,
    enriched_df,
    monthly_by_category_df,
    yearly_by_member_df,
    avg_amount_by_year_df,
):
    print("\n=== REPORT ANSWERS ===")

    total_transactions = transactions_df.count()
    unique_members = transactions_df.select("member_id").distinct().count()
    unique_merchants = transactions_df.select("merchant_id").distinct().count()
    unique_categories = transactions_df.select("category_id").distinct().count()

    null_or_empty_amounts = transactions_df.filter(
        F.col("amount").isNull() | (F.trim(F.col("amount").cast("string")) == "")
    ).count()

    raw_date_summary = transactions_df.select(
        F.min(F.to_date("date", "yyyy-MM-dd")).alias("min_date"),
        F.max(F.to_date("date", "yyyy-MM-dd")).alias("max_date"),
    ).collect()[0]

    staged_date_summary = staged_transactions_df.select(
        F.min(F.to_date("date", "yyyy-MM-dd")).alias("min_date"),
        F.max(F.to_date("date", "yyyy-MM-dd")).alias("max_date"),
    ).collect()[0]

    missing_merchants = enriched_df.filter(F.col("merchant_name").isNull()).count()

    print(f"Total transactions: {total_transactions}")
    print(
        "Unique family members / merchants / categories: "
        f"{unique_members} / {unique_merchants} / {unique_categories}"
    )
    print(f"Null or empty amount rows: {null_or_empty_amounts}")
    print(
        f"Date range: {raw_date_summary['min_date']} to {raw_date_summary['max_date']}"
    )
    print(
        "Valid staged date range: "
        f"{staged_date_summary['min_date']} to {staged_date_summary['max_date']}"
    )
    print(f"Transactions with no matching merchant: {missing_merchants}")

    print("\n=== AVG AMOUNT BY YEAR + YOY ===")
    yoy_window = Window.orderBy("year")
    avg_yoy_df = (
        avg_amount_by_year_df.orderBy("year")
        .withColumn("prev_avg", F.lag("avg_amount").over(yoy_window))
        .withColumn(
            "yoy_change_pct",
            F.when(F.col("prev_avg").isNull(), None).otherwise(
                ((F.col("avg_amount") - F.col("prev_avg")) / F.col("prev_avg")) * 100
            ),
        )
    )
    avg_yoy_df.show(20, False)

    print("\n=== TOP CATEGORY BY TOTAL SPENDING ===")
    top_category_df = (
        monthly_by_category_df.groupBy("category_name")
        .agg(F.sum("total_amount").alias("total_spending"))
        .orderBy(F.desc("total_spending"))
    )
    top_category_df.show(20, False)

    print("\n=== FASTEST GROWING CATEGORY 2016 TO 2025 ===")
    category_year_df = (
        monthly_by_category_df.withColumn("year", F.substring("year_month", 1, 4).cast("int"))
        .groupBy("category_name", "year")
        .agg(F.sum("total_amount").alias("year_total"))
    )

    start_df = category_year_df.filter(F.col("year") == 2016).select(
        F.col("category_name").alias("cat"),
        F.col("year_total").alias("start_total"),
    )

    end_df = category_year_df.filter(F.col("year") == 2025).select(
        F.col("category_name").alias("cat"),
        F.col("year_total").alias("end_total"),
    )

    growth_df = (
        start_df.join(end_df, on="cat", how="inner")
        .withColumn(
            "growth_pct",
            F.when(
                F.col("start_total") != 0,
                ((F.col("end_total") - F.col("start_total")) / F.col("start_total")) * 100,
            ),
        )
        .orderBy(F.desc("growth_pct"))
    )
    growth_df.show(20, False)

    print("\n=== SPENDING BY FAMILY MEMBER ===")
    member_total_df = (
        yearly_by_member_df.groupBy("member_id")
        .agg(F.sum("total_amount").alias("total_spending"))
        .orderBy(F.desc("total_spending"))
    )
    member_total_df.show(20, False)

    print("\n=== TOP CATEGORY FOR EACH FAMILY MEMBER ===")
    member_category_df = (
        enriched_df.groupBy("member_id", "category_name")
        .agg(F.sum("amount").alias("total_spending"))
    )
    member_rank_window = Window.partitionBy("member_id").orderBy(F.desc("total_spending"))
    member_top_category_df = (
        member_category_df.withColumn(
            "rank", F.row_number().over(member_rank_window)
        )
        .filter(F.col("rank") == 1)
        .orderBy("member_id")
    )
    member_top_category_df.show(20, False)

    print("\n=== SPENDING TIER PERCENTAGES ===")
    valid_transaction_count = enriched_df.count()
    tier_order = (
        F.when(F.col("spending_tier") == "micro", 1)
        .when(F.col("spending_tier") == "small", 2)
        .when(F.col("spending_tier") == "medium", 3)
        .when(F.col("spending_tier") == "large", 4)
        .otherwise(99)
    )

    tier_percent_df = (
        enriched_df.groupBy("spending_tier")
        .agg(F.count("*").alias("txn_count"))
        .withColumn("pct", (F.col("txn_count") / F.lit(valid_transaction_count)) * 100)
        .orderBy(tier_order)
    )
    tier_percent_df.show(20, False)

    print("\n=== SPENDING TIER DISTRIBUTION BY YEAR ===")
    tier_year_df = (
        enriched_df.withColumn("year", F.year(F.to_date("date", "yyyy-MM-dd")))
        .groupBy("year", "spending_tier")
        .agg(F.count("*").alias("txn_count"))
    )

    year_total_df = (
        enriched_df.withColumn("year", F.year(F.to_date("date", "yyyy-MM-dd")))
        .groupBy("year")
        .agg(F.count("*").alias("year_total"))
    )

    tier_year_pct_df = (
        tier_year_df.join(year_total_df, on="year")
        .withColumn("pct", (F.col("txn_count") / F.col("year_total")) * 100)
        .groupBy("year")
        .pivot("spending_tier", ["micro", "small", "medium", "large"])
        .agg(F.first(F.round("pct", 2)))
        .orderBy("year")
    )
    tier_year_pct_df.show(50, False)

    print("\n=== NEEDS / WANTS / SAVINGS ===")
    grand_total = enriched_df.agg(F.sum("amount").alias("grand_total")).collect()[0][
        "grand_total"
    ]

    budget_order = (
        F.when(F.col("budget_type") == "needs", 1)
        .when(F.col("budget_type") == "wants", 2)
        .when(F.col("budget_type") == "savings", 3)
        .otherwise(99)
    )

    budget_df = (
        enriched_df.groupBy("budget_type")
        .agg(F.sum("amount").alias("total_spending"))
        .withColumn("percentage", (F.col("total_spending") / F.lit(grand_total)) * 100)
        .orderBy(budget_order)
    )
    budget_df.show(20, False)

    print("\n=== MONTHLY GROCERY SPENDING ===")
    grocery_monthly_df = (
        monthly_by_category_df.filter(F.lower(F.col("category_name")) == "groceries")
        .select("year_month", F.col("total_amount").alias("monthly_grocery_total"))
        .orderBy("year_month")
    )
    grocery_monthly_df.show(50, False)

    avg_monthly_grocery = grocery_monthly_df.agg(
        F.avg("monthly_grocery_total").alias("avg_monthly_grocery")
    ).collect()[0]["avg_monthly_grocery"]

    print(f"Average monthly grocery spending: {avg_monthly_grocery}")


def main():
    spark = build_spark()

    project_root = Path(__file__).resolve().parent
    data_dir = project_root / "data"
    output_dir = project_root / "output"

    transactions_df, categories_df, merchants_df = read_input_data(spark, data_dir)

    write_raw_layer(transactions_df, categories_df, merchants_df, output_dir)

    staged_transactions_df = write_staged_layer(transactions_df, output_dir)

    enriched_df = enrich_with_lookups(
        staged_transactions_df, categories_df, merchants_df
    )
    enriched_df = categorize_spending(enriched_df)

    (
        monthly_by_category_df,
        yearly_by_member_df,
        top_merchants_by_year_df,
        avg_amount_by_year_df,
    ) = build_analytics(enriched_df)

    write_analytics_layer(
        enriched_df,
        monthly_by_category_df,
        yearly_by_member_df,
        top_merchants_by_year_df,
        avg_amount_by_year_df,
        output_dir,
    )

    print_report_answers(
        transactions_df,
        staged_transactions_df,
        enriched_df,
        monthly_by_category_df,
        yearly_by_member_df,
        avg_amount_by_year_df,
    )

    spark.stop()


if __name__ == "__main__":
    main()
    