
import sys
from datetime import datetime, timezone

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, trim, current_date, lit
from pyspark.sql.types import StructType, StructField, StringType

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
# 2. S3 Paths
# --------------------------------------------------

SILVER_PATH = "s3://financial-lakehouse-kranthi-2026/silver/nav_history/"

REPORT_BASE_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "quarantine/data_quality_reports/nav_history/"
)

# --------------------------------------------------
# 3. Read NAV Silver Data
# --------------------------------------------------

df = spark.read.parquet(SILVER_PATH)

total_records = df.count()

results = []

def add_result(rule_name, observed_value, passed):
    results.append((
        rule_name,
        str(observed_value),
        "PASS" if passed else "FAIL"
    ))

def count_records(condition):
    return df.filter(condition).count()

# --------------------------------------------------
# 4. Data Quality Rules
# --------------------------------------------------

# Rule 1: Dataset must not be empty
add_result(
    "DATASET_NOT_EMPTY",
    total_records,
    total_records > 0
)

# Rule 2: Duplicate NAV IDs
duplicate_nav_ids = (
    df.groupBy("nav_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

add_result(
    "DUPLICATE_NAV_ID",
    duplicate_nav_ids,
    duplicate_nav_ids == 0
)

# Rule 3: Duplicate AMC + Scheme + NAV Date
duplicate_scheme_dates = (
    df.groupBy("amc_id", "scheme_id", "nav_date")
    .count()
    .filter(col("count") > 1)
    .count()
)

add_result(
    "DUPLICATE_AMC_SCHEME_DATE",
    duplicate_scheme_dates,
    duplicate_scheme_dates == 0
)

# Rule 4: Null NAV ID
null_nav_id = count_records(col("nav_id").isNull())
add_result("NULL_NAV_ID", null_nav_id, null_nav_id == 0)

# Rule 5: Null AMC ID
null_amc_id = count_records(col("amc_id").isNull())
add_result("NULL_AMC_ID", null_amc_id, null_amc_id == 0)

# Rule 6: Null Scheme ID
null_scheme_id = count_records(col("scheme_id").isNull())
add_result("NULL_SCHEME_ID", null_scheme_id, null_scheme_id == 0)

# Rule 7: Null NAV Date
null_nav_date = count_records(col("nav_date").isNull())
add_result("NULL_NAV_DATE", null_nav_date, null_nav_date == 0)

# Rule 8: Null NAV Value
null_nav_value = count_records(col("nav_value").isNull())
add_result("NULL_NAV_VALUE", null_nav_value, null_nav_value == 0)

# Rule 9: Empty required identifiers
empty_identifiers = count_records(
    (trim(col("nav_id")) == "") |
    (trim(col("amc_id")) == "") |
    (trim(col("scheme_id")) == "")
)

add_result(
    "EMPTY_REQUIRED_IDENTIFIERS",
    empty_identifiers,
    empty_identifiers == 0
)

# Rule 10: Invalid NAV value
invalid_nav_value = count_records(
    col("nav_value").isNotNull() & (col("nav_value") <= 0)
)

add_result(
    "INVALID_NAV_VALUE",
    invalid_nav_value,
    invalid_nav_value == 0
)

# Rule 11: Invalid currency
invalid_currency = count_records(
    col("currency").isNull() | (trim(col("currency")) != "INR")
)

add_result(
    "INVALID_CURRENCY",
    invalid_currency,
    invalid_currency == 0
)

# Rule 12: Future NAV date
future_nav_date = count_records(
    col("nav_date") > current_date()
)

add_result(
    "FUTURE_NAV_DATE",
    future_nav_date,
    future_nav_date == 0
)

# Rule 13: Missing scheme name or created timestamp
missing_metadata = count_records(
    col("scheme_name").isNull() |
    (trim(col("scheme_name")) == "") |
    col("created_at").isNull()
)

add_result(
    "MISSING_NAV_METADATA",
    missing_metadata,
    missing_metadata == 0
)

# --------------------------------------------------
# 5. Create Data Quality Report
# --------------------------------------------------

schema = StructType([
    StructField("rule_name", StringType(), False),
    StructField("observed_value", StringType(), False),
    StructField("status", StringType(), False)
])

report_df = spark.createDataFrame(results, schema)

run_timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

report_path = (
    REPORT_BASE_PATH +
    "run_timestamp=" + run_timestamp + "/"
)

report_df.coalesce(1).write.mode("errorifexists").option(
    "header", "true"
).csv(report_path)

# --------------------------------------------------
# 6. Print Results
# --------------------------------------------------

report_df.show(20, truncate=False)

failed_rules = report_df.filter(col("status") == "FAIL").count()

print("NAV DATA QUALITY SUMMARY")
print("Total Records:", total_records)
print("Total Rules:", len(results))
print("Failed Rules:", failed_rules)
print("Report Path:", report_path)

if failed_rules > 0:
    raise Exception("NAV Data Quality Validation Failed")

job.commit()
