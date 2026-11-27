from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    sum,
    when,
    round
)

spark = SparkSession.builder \
    .appName("FinancialLakehouse-Gold-Transformation") \
    .getOrCreate()

# Read Silver layer
silver_path = "/workspace/data/silver/financial_transactions"

df = spark.read.parquet(silver_path)

print("Silver record count:", df.count())

# AMC-wise transaction aggregation
gold_df = df.groupBy("amc_id") \
    .agg(
        count("*").alias("total_transactions"),

        sum(
            when(df.transaction_type == "PURCHASE", 1).otherwise(0)
        ).alias("purchase_transactions"),

        sum(
            when(df.transaction_type == "REDEMPTION", 1).otherwise(0)
        ).alias("redemption_transactions"),

        sum(
            when(df.transaction_type == "SWITCH", 1).otherwise(0)
        ).alias("switch_transactions"),

        round(sum("amount_inr"), 2).alias("total_transaction_amount_inr")
    )

# Write Gold layer
gold_path = "/workspace/data/gold/amc_transaction_summary"

gold_df.write \
    .mode("overwrite") \
    .parquet(gold_path)

print("Gold AMC-wise summary created successfully.")

gold_df.show(truncate=False)

spark.stop()