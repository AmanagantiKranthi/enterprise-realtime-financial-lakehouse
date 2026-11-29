
import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql.functions import (
    col,
    trim,
    expr
)

from pyspark.sql.types import StringType


# ==================================================
# 1. INITIALIZE AWS GLUE JOB
# ==================================================

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# ==================================================
# 2. SOURCE AND TARGET CONFIGURATION
# ==================================================

SOURCE_DATABASE = "financial_lakehouse_db"

SOURCE_TABLE = "investor_investor_onboarding"

TARGET_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "silver/investor_onboarding/"
)


# ==================================================
# 3. READ BRONZE DATA FROM AWS GLUE CATALOG
# ==================================================

print("Reading Investor Bronze data...")

source_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=SOURCE_DATABASE,
    table_name=SOURCE_TABLE
)

df = source_dyf.toDF()

bronze_count = df.count()

print("Bronze record count:", bronze_count)

if bronze_count == 0:
    raise Exception("Bronze dataset is empty")


# ==================================================
# 4. TRIM STRING COLUMNS
# ==================================================

print("Cleaning string columns...")

for field in df.schema.fields:

    if isinstance(field.dataType, StringType):

        df = df.withColumn(
            field.name,
            trim(col(field.name))
        )


# ==================================================
# 5. SAFE DATA TYPE CONVERSION
# ==================================================

print("Converting data types...")

df = (
    df
    .withColumn(
        "date_of_birth",
        expr("try_cast(date_of_birth AS DATE)")
    )
    .withColumn(
        "onboarding_date",
        expr("try_cast(onboarding_date AS DATE)")
    )
    .withColumn(
        "mobile_number",
        col("mobile_number").cast("string")
    )
)


# ==================================================
# 6. REMOVE DUPLICATE INVESTOR RECORDS
# ==================================================

print("Removing duplicate investor records...")

before_dedup_count = df.count()

df = df.dropDuplicates(["investor_id"])

after_dedup_count = df.count()

duplicate_count = (
    before_dedup_count - after_dedup_count
)

print("Duplicate records removed:", duplicate_count)


# ==================================================
# 7. FILTER INVALID RECORDS
# ==================================================

print("Applying mandatory field validations...")

required_string_columns = [
    "investor_id",
    "investor_name",
    "gender",
    "email",
    "mobile_number",
    "city",
    "state",
    "pan_number",
    "kyc_status",
    "investor_type",
    "risk_profile",
    "status"
]

required_date_columns = [
    "date_of_birth",
    "onboarding_date"
]

# Validate required string columns

for column_name in required_string_columns:

    df = df.filter(
        col(column_name).isNotNull()
        & (trim(col(column_name)) != "")
    )


# Validate required date columns

for column_name in required_date_columns:

    df = df.filter(
        col(column_name).isNotNull()
    )


# ==================================================
# 8. FINAL DATA QUALITY CHECK
# ==================================================

print("Performing final data quality check...")

final_count = df.count()

rejected_count = bronze_count - final_count

print("Bronze records:", bronze_count)
print("Duplicate records removed:", duplicate_count)
print("Final Silver records:", final_count)
print("Total records not retained:", rejected_count)

if final_count == 0:
    raise Exception(
        "Data Quality Failure: No valid investor records"
    )

if df.filter(col("investor_id").isNull()).count() > 0:
    raise Exception("Null investor_id found")

if df.groupBy("investor_id").count().filter(
    col("count") > 1
).count() > 0:
    raise Exception("Duplicate investor_id found")


# ==================================================
# 9. WRITE SILVER DATA AS PARQUET
# ==================================================

print("Writing Investor Silver data...")

(
    df.write
    .mode("overwrite")
    .format("parquet")
    .save(TARGET_PATH)
)

print("Silver output location:", TARGET_PATH)


# ==================================================
# 10. COMPLETE AWS GLUE JOB
# ==================================================

print("Investor Bronze-to-Silver ETL completed successfully")

job.commit()
