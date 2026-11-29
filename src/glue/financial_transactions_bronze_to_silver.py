
import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql.functions import col, trim, to_date
from pyspark.sql.types import DecimalType


# --------------------------------------------------
# 1. Initialize Glue Job
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# --------------------------------------------------
# 2. S3 Paths
# --------------------------------------------------

BRONZE_PATH = "s3://financial-lakehouse-kranthi-2026/bronze/ingestion_date=2026-11-28/financial_transactions.csv"

SILVER_PATH = "s3://financial-lakehouse-kranthi-2026/silver/financial_transactions/"


# --------------------------------------------------
# 3. Read Bronze CSV
# --------------------------------------------------

bronze_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(BRONZE_PATH)
)

bronze_count = bronze_df.count()

print("Bronze record count:", bronze_count)


# --------------------------------------------------
# 4. Remove Duplicate Transactions
# --------------------------------------------------

silver_df = bronze_df.dropDuplicates(["transaction_id"])


# --------------------------------------------------
# 5. Clean String Columns
# --------------------------------------------------

silver_df = (
    silver_df
    .withColumn("transaction_id", trim(col("transaction_id")))
    .withColumn("investor_id", trim(col("investor_id")))
)


# --------------------------------------------------
# 6. Convert Data Types
# --------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "amount_inr",
        col("amount_inr").cast(DecimalType(18, 2))
    )
    .withColumn(
        "transaction_date",
        to_date(col("transaction_date"))
    )
)


# --------------------------------------------------
# 7. Remove Invalid Records
# --------------------------------------------------

silver_df = silver_df.filter(
    col("transaction_id").isNotNull() &
    (col("transaction_id") != "") &
    col("investor_id").isNotNull() &
    (col("investor_id") != "") &
    col("amount_inr").isNotNull() &
    col("transaction_date").isNotNull()
)

silver_count = silver_df.count()

print("Silver record count:", silver_count)


# --------------------------------------------------
# 8. Validate Dataset
# --------------------------------------------------

if bronze_count != 10000:
    raise Exception(
        f"Unexpected Bronze count: {bronze_count}"
    )

if silver_count != 10000:
    raise Exception(
        f"Unexpected Silver count: {silver_count}"
    )

print("Transaction count validation PASSED")


# --------------------------------------------------
# 9. Write Silver Parquet
# --------------------------------------------------

(
    silver_df.write
    .mode("overwrite")
    .parquet(SILVER_PATH)
)

print("Silver Parquet data written successfully")


# --------------------------------------------------
# 10. Complete Glue Job
# --------------------------------------------------

job.commit()

print("Financial Transactions Bronze-to-Silver ETL COMPLETED")
