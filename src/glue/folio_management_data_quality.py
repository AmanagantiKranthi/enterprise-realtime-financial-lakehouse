
import sys
import logging
from datetime import datetime, timezone

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    trim,
    count,
    countDistinct,
    sum as spark_sum,
    when,
    lit,
    current_date,
    regexp_extract,
    date_format
)
from pyspark.sql.types import StringType


# --------------------------------------------------
# 1. Job Initialization
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("FolioDataQuality")

logger.info("Folio Data Quality Job started")


# --------------------------------------------------
# 2. Configuration
# --------------------------------------------------

DATABASE = "financial_lakehouse_db"
TABLE_NAME = "silver_folio_management"

REPORT_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "quarantine/data_quality_reports/folio_management/"
)

EXPECTED_AMC_SCHEMES = {
    "BHARAT_GROWTH_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund"
    },
    "DECCAN_INVESTMENT_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund"
    },
    "INDIA_PRIME_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund"
    },
    "SOUTHERN_WEALTH_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund"
    }
}


# --------------------------------------------------
# 3. Read Silver Dataset
# --------------------------------------------------

logger.info("Reading Silver Folio Catalog table")

dyf = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name=TABLE_NAME
)

df = dyf.toDF()

total_records = df.count()

logger.info("Total records: %s", total_records)

if total_records == 0:
    raise Exception("Silver Folio dataset is empty")


# --------------------------------------------------
# 4. Helper Function
# --------------------------------------------------

def invalid_count(condition):
    result = df.filter(condition).count()
    return result


# --------------------------------------------------
# 5. Data Quality Rules
# --------------------------------------------------

rules = []


def add_rule(rule_name, failed_records):
    status = "PASS" if failed_records == 0 else "FAIL"

    rules.append({
        "rule_name": rule_name,
        "status": status,
        "observed_value": str(failed_records)
    })

    logger.info(
        "%s : %s : %s",
        rule_name,
        status,
        failed_records
    )


# Rule 1: Dataset not empty

add_rule(
    "DATASET_NOT_EMPTY",
    0 if total_records > 0 else 1
)


# Rule 2: Duplicate Folio IDs

duplicate_folios = (
    total_records
    - df.select("folio_id").distinct().count()
)

add_rule(
    "DUPLICATE_FOLIO_ID",
    duplicate_folios
)


# Rule 3: Null Folio IDs

add_rule(
    "NULL_FOLIO_ID",
    invalid_count(col("folio_id").isNull())
)


# Rule 4: Null Investor IDs

add_rule(
    "NULL_INVESTOR_ID",
    invalid_count(col("investor_id").isNull())
)


# Rule 5: Null AMC IDs

add_rule(
    "NULL_AMC_ID",
    invalid_count(col("amc_id").isNull())
)


# Rule 6: Null Scheme IDs

add_rule(
    "NULL_SCHEME_ID",
    invalid_count(col("scheme_id").isNull())
)


# Rule 7: Invalid Folio ID format

add_rule(
    "INVALID_FOLIO_ID",
    invalid_count(
        ~col("folio_id").rlike("^FOLIO[0-9]{6}$")
        | col("folio_id").isNull()
    )
)


# Rule 8: Invalid Holding Mode

add_rule(
    "INVALID_HOLDING_MODE",
    invalid_count(
        ~col("holding_mode").isin("SINGLE", "JOINT")
        | col("holding_mode").isNull()
    )
)


# Rule 9: Invalid Nominee Status

add_rule(
    "INVALID_NOMINEE_STATUS",
    invalid_count(
        ~col("nominee_status").isin("YES", "NO")
        | col("nominee_status").isNull()
    )
)


# Rule 10: Invalid Folio Status

add_rule(
    "INVALID_FOLIO_STATUS",
    invalid_count(
        ~col("status").isin("ACTIVE", "INACTIVE")
        | col("status").isNull()
    )
)


# Rule 11: Null Folio Open Date

add_rule(
    "NULL_FOLIO_OPEN_DATE",
    invalid_count(col("folio_open_date").isNull())
)


# Rule 12: Future Folio Open Date

add_rule(
    "FUTURE_FOLIO_OPEN_DATE",
    invalid_count(
        col("folio_open_date") > current_date()
    )
)


# Rule 13: Invalid AMC-Scheme-Name Combination

expected_rows = []

for amc, schemes in EXPECTED_AMC_SCHEMES.items():
    for scheme_id, scheme_name in schemes.items():
        expected_rows.append(
            (amc, scheme_id, scheme_name)
        )

expected_df = spark.createDataFrame(
    expected_rows,
    ["expected_amc_id", "expected_scheme_id", "expected_scheme_name"]
)

invalid_scheme_rows = (
    df.alias("actual")
    .join(
        expected_df.alias("expected"),
        (
            (col("actual.amc_id") == col("expected.expected_amc_id"))
            & (col("actual.scheme_id") == col("expected.expected_scheme_id"))
            & (col("actual.scheme_name") == col("expected.expected_scheme_name"))
        ),
        "left_anti"
    )
    .count()
)

add_rule(
    "INVALID_AMC_SCHEME_NAME",
    invalid_scheme_rows
)


# --------------------------------------------------
# 6. Build Data Quality Report
# --------------------------------------------------

run_timestamp = datetime.now(timezone.utc).strftime(
    "%Y-%m-%d %H:%M:%S"
)

report_rows = [
    (
        item["rule_name"],
        item["status"],
        item["observed_value"],
        run_timestamp
    )
    for item in rules
]

report_df = spark.createDataFrame(
    report_rows,
    [
        "rule_name",
        "status",
        "observed_value",
        "run_timestamp"
    ]
)


# --------------------------------------------------
# 7. Write Report to S3
# --------------------------------------------------

report_output_path = (
    REPORT_PATH
    + "run_timestamp="
    + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    + "/"
)

(
    report_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv(report_output_path)
)

logger.info(
    "Data Quality report saved to %s",
    report_output_path
)


# --------------------------------------------------
# 8. Final Summary
# --------------------------------------------------

passed_rules = sum(
    1 for item in rules
    if item["status"] == "PASS"
)

failed_rules = sum(
    1 for item in rules
    if item["status"] == "FAIL"
)

logger.info("Total records: %s", total_records)
logger.info("Rules passed: %s", passed_rules)
logger.info("Rules failed: %s", failed_rules)

if failed_rules > 0:
    raise Exception(
        f"Folio Data Quality failed: {failed_rules} rules failed"
    )

logger.info("All Folio Data Quality rules passed")

job.commit()
