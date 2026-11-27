
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim
from pyspark.sql.types import DecimalType

BASE_DIR = Path(__file__).resolve().parents[2]

BRONZE_PATH = (
    BASE_DIR
    / "data"
    / "bronze"
    / "financial_transactions"
    / "ingestion_date=2026-11-27"
    / "financial_transactions.csv"
)

SILVER_PATH = BASE_DIR / "data" / "silver" / "financial_transactions"

def main():
    spark = (
        SparkSession.builder
        .appName("FinancialDataSilverTransformation")
        .master("local[*]")
        .getOrCreate()
    )

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(str(BRONZE_PATH))
    )

    print("Bronze record count:", df.count())

    df = df.dropDuplicates(["transaction_id"])

    df = (
        df
        .withColumn("transaction_id", trim(col("transaction_id")))
        .withColumn("investor_id", trim(col("investor_id")))
        .withColumn("amount_inr", col("amount_inr").cast(DecimalType(18, 2)))
        .withColumn("transaction_date", col("transaction_date").cast("date"))
    )

    df = df.filter(
        col("transaction_id").isNotNull()
        & col("investor_id").isNotNull()
        & col("amount_inr").isNotNull()
        & col("transaction_date").isNotNull()
    )

    print("Silver record count:", df.count())

    (
        df.write
        .mode("overwrite")
        .parquet(str(SILVER_PATH))
    )

    print("Silver Parquet data created successfully.")
    print("Silver output:", SILVER_PATH)

    spark.stop()


if __name__ == "__main__":
    main()
