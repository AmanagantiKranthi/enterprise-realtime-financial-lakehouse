
import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql.functions import (
    col,
    trim,
    to_date,
    current_date,
    lit
)

from pyspark.sql.types import DecimalType


# --------------------------------------------------
# 1. Initialize Glue Job
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# --------------------------------------------------
# 2. Define S3 Paths
# --------------------------------------------------

BRONZE_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "bronze/nav_history/"
)

SILVER_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "silver/nav_history/"
)


# --------------------------------------------------
# 3. Read Bronze NAV CSV
# --------------------------------------------------

print("Reading NAV Bronze data...")

bronze_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(BRONZE_PATH)
)

bronze_count = bronze_df.count()

print("Bronze NAV records:", bronze_count)


# --------------------------------------------------
# 4. Clean String Columns
# --------------------------------------------------

silver_df = bronze_df

string_columns = [
    "nav_id",
    "amc_id",
    "scheme_id",
    "scheme_name",
    "currency"
]

for column_name in string_columns:
    silver_df = silver_df.withColumn(
        column_name,
        trim(col(column_name))
    )


# --------------------------------------------------
# 5. Convert Data Types
# --------------------------------------------------

silver_df = (
    silver_df
    .withColumn(
        "nav_date",
        to_date(col("nav_date"), "yyyy-MM-dd")
    )
    .withColumn(
        "nav_value",
        col("nav_value").cast(DecimalType(18, 4))
    )
    .withColumn(
        "created_at",
        col("created_at").cast("timestamp")
    )
)


# --------------------------------------------------
# 6. Remove Duplicate NAV Records
# --------------------------------------------------

silver_df = silver_df.dropDuplicates(
    ["amc_id", "scheme_id", "nav_date"]
)


# --------------------------------------------------
# 7. Validate Mandatory Fields
# --------------------------------------------------

silver_df = silver_df.filter(
    col("nav_id").isNotNull() &
    (col("nav_id") != "") &
    col("amc_id").isNotNull() &
    (col("amc_id") != "") &
    col("scheme_id").isNotNull() &
    (col("scheme_id") != "") &
    col("scheme_name").isNotNull() &
    (col("scheme_name") != "") &
    col("nav_date").isNotNull() &
    col("nav_value").isNotNull() &
    (col("nav_value") > 0) &
    col("created_at").isNotNull() &
    (col("currency") == "INR") &
    (col("nav_date") <= current_date())
)


# --------------------------------------------------
# 8. Validate Final Dataset
# --------------------------------------------------

silver_count = silver_df.count()

print("Silver NAV records:", silver_count)

if bronze_count != 5220:
    raise Exception(
        f"Unexpected Bronze NAV count: {bronze_count}"
    )

if silver_count != 5220:
    raise Exception(
        f"Unexpected Silver NAV count: {silver_count}"
    )

print("NAV record count validation PASSED")


# --------------------------------------------------
# 9. Write Silver Parquet
# --------------------------------------------------

(
    silver_df.write
    .mode("overwrite")
    .parquet(SILVER_PATH)
)

print("NAV Silver Parquet written successfully")


# --------------------------------------------------
# 10. Complete Glue Job
# --------------------------------------------------

job.commit()

print("NAV Bronze-to-Silver ETL COMPLETED")
