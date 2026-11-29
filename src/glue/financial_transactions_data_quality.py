
import sys
from datetime import datetime

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql.functions import (
    col,
    trim,
    current_date
)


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
# 2. Define S3 Paths
# --------------------------------------------------

SILVER_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "silver/financial_transactions/"
)

DQ_BASE_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "quarantine/data_quality_reports/"
)

# Generate a unique folder for every execution
RUN_TIMESTAMP = datetime.utcnow().strftime(
    "%Y%m%dT%H%M%S%fZ"
)

DQ_REPORT_PATH = (
    DQ_BASE_PATH
    + f"run_timestamp={RUN_TIMESTAMP}/"
)

print("DQ Report Output:", DQ_REPORT_PATH)


# --------------------------------------------------
# 3. Read Silver Parquet Data
# --------------------------------------------------

print("Reading Silver data from S3...")

df = spark.read.parquet(SILVER_PATH)

total_records = df.count()

print(f"Total records: {total_records}")


# --------------------------------------------------
# 4. Data Quality Checks
# --------------------------------------------------

results = []


# Check 1: Dataset must not be empty

results.append((
    "DATASET_NOT_EMPTY",
    total_records > 0,
    total_records,
    "Dataset must contain at least one record"
))


# Check 2: Duplicate transaction IDs

duplicate_count = (
    total_records
    - df.select("transaction_id").distinct().count()
)

results.append((
    "DUPLICATE_TRANSACTION_ID",
    duplicate_count == 0,
    duplicate_count,
    "Duplicate transaction IDs must be zero"
))


# Check 3: Required columns must not contain NULL

required_columns = [
    "transaction_id",
    "investor_id",
    "amc_id",
    "amount_inr",
    "transaction_date"
]

for column_name in required_columns:

    null_count = df.filter(
        col(column_name).isNull()
    ).count()

    results.append((
        f"NULL_{column_name.upper()}",
        null_count == 0,
        null_count,
        f"{column_name} must not contain NULL values"
    ))


# Check 4: Empty strings

string_columns = [
    "transaction_id",
    "investor_id",
    "amc_id",
    "scheme_id"
]

for column_name in string_columns:

    empty_count = df.filter(
        col(column_name).isNotNull() &
        (trim(col(column_name)) == "")
    ).count()

    results.append((
        f"EMPTY_{column_name.upper()}",
        empty_count == 0,
        empty_count,
        f"{column_name} must not contain empty strings"
    ))


# Check 5: Invalid transaction amounts

invalid_amount_count = df.filter(
    col("amount_inr") <= 0
).count()

results.append((
    "INVALID_AMOUNT",
    invalid_amount_count == 0,
    invalid_amount_count,
    "Transaction amount must be greater than zero"
))


# Check 6: Future transaction dates

future_date_count = df.filter(
    col("transaction_date") > current_date()
).count()

results.append((
    "FUTURE_TRANSACTION_DATE",
    future_date_count == 0,
    future_date_count,
    "Transaction date must not be in the future"
))


# --------------------------------------------------
# 5. Generate Data Quality Report
# --------------------------------------------------

report_data = [
    (
        rule_name,
        "PASS" if passed else "FAIL",
        int(observed_value),
        description
    )
    for rule_name, passed, observed_value, description in results
]

report_df = spark.createDataFrame(
    report_data,
    [
        "rule_name",
        "status",
        "observed_value",
        "description"
    ]
)

print("Data Quality Results:")

report_df.show(truncate=False)


# --------------------------------------------------
# 6. Save Report to Unique S3 Folder
# --------------------------------------------------

print("Saving Data Quality Report to S3...")

(
    report_df.coalesce(1)
    .write
    .mode("errorifexists")
    .option("header", "true")
    .csv(DQ_REPORT_PATH)
)

print("Data Quality Report saved successfully")


# --------------------------------------------------
# 7. Fail Job if Any Validation Fails
# --------------------------------------------------

failed_rules = [
    result for result in results
    if not result[1]
]

if failed_rules:

    print("DATA QUALITY VALIDATION FAILED")

    for rule in failed_rules:
        print(f"Failed Rule: {rule[0]}")

    raise Exception(
        f"Data Quality Failed: {len(failed_rules)} rules failed"
    )

else:

    print("ALL DATA QUALITY CHECKS PASSED")

    job.commit()

    print("Glue Data Quality Job completed successfully")
