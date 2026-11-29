
import sys
from datetime import datetime, timezone

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel


# --------------------------------------------------
# 1. INITIALIZE GLUE JOB
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# --------------------------------------------------
# 2. CONFIGURATION
# --------------------------------------------------

DATABASE = "financial_lakehouse_db"
TABLE = "investor_onboarding"

REPORT_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "quarantine/data_quality_reports/investor_onboarding/"
)

VALID_KYC = ["VERIFIED", "PENDING", "REJECTED"]
VALID_INVESTOR_TYPES = ["INDIVIDUAL", "CORPORATE"]
VALID_RISK_PROFILES = ["LOW", "MEDIUM", "HIGH"]


# --------------------------------------------------
# 3. READ SILVER DATA
# --------------------------------------------------

df = (
    glueContext.create_dynamic_frame.from_catalog(
        database=DATABASE,
        table_name=TABLE
    )
    .toDF()
)

df = df.persist(StorageLevel.MEMORY_AND_DISK)

total_records = df.count()

if total_records == 0:
    raise ValueError("DATASET_NOT_EMPTY failed: No records found")


# --------------------------------------------------
# 4. NORMALIZE VALIDATION VALUES
# --------------------------------------------------

def normalized(column_name):
    return F.upper(F.trim(F.col(column_name).cast("string")))


# --------------------------------------------------
# 5. DATA QUALITY METRICS
# --------------------------------------------------

metrics = df.agg(

    F.count("*").alias("total_records"),

    F.countDistinct("investor_id").alias("unique_investor_ids"),

    F.countDistinct("pan_number").alias("unique_pan_numbers"),

    F.count(
        F.when(
            F.col("investor_id").isNull() |
            (F.trim(F.col("investor_id")) == ""),
            1
        )
    ).alias("invalid_investor_id"),

    F.count(
        F.when(
            F.col("investor_name").isNull() |
            (F.trim(F.col("investor_name")) == ""),
            1
        )
    ).alias("invalid_investor_name"),

    F.count(
        F.when(
            F.col("email").isNull() |
            (F.trim(F.col("email")) == ""),
            1
        )
    ).alias("invalid_email"),

    F.count(
        F.when(
            F.col("mobile_number").isNull() |
            (~F.col("mobile_number").cast("string").rlike("^[0-9]{10}$")),
            1
        )
    ).alias("invalid_mobile_number"),

    F.count(
        F.when(
            F.col("pan_number").isNull() |
            (F.trim(F.col("pan_number")) == ""),
            1
        )
    ).alias("invalid_pan_number"),

    F.count(
        F.when(
            F.col("date_of_birth").isNull() |
            (F.col("date_of_birth") > F.current_date()),
            1
        )
    ).alias("invalid_date_of_birth"),

    F.count(
        F.when(
            F.col("onboarding_date").isNull() |
            (F.col("onboarding_date") > F.current_date()),
            1
        )
    ).alias("invalid_onboarding_date"),

    F.count(
        F.when(
            F.col("kyc_status").isNull() |
            (~normalized("kyc_status").isin(VALID_KYC)),
            1
        )
    ).alias("invalid_kyc_status"),

    F.count(
        F.when(
            F.col("investor_type").isNull() |
            (~normalized("investor_type").isin(VALID_INVESTOR_TYPES)),
            1
        )
    ).alias("invalid_investor_type"),

    F.count(
        F.when(
            F.col("risk_profile").isNull() |
            (~normalized("risk_profile").isin(VALID_RISK_PROFILES)),
            1
        )
    ).alias("invalid_risk_profile")

).first().asDict()


# --------------------------------------------------
# 6. DUPLICATE VALIDATION
# --------------------------------------------------

duplicate_investor_ids = (
    df.groupBy("investor_id")
      .count()
      .filter(F.col("count") > 1)
      .count()
)

duplicate_pan_numbers = (
    df.filter(
        F.col("pan_number").isNotNull() &
        (F.trim(F.col("pan_number")) != "")
    )
    .groupBy("pan_number")
    .count()
    .filter(F.col("count") > 1)
    .count()
)


# --------------------------------------------------
# 7. BUILD QUALITY REPORT
# --------------------------------------------------

checks = [
    ("DATASET_NOT_EMPTY", total_records > 0, total_records),
    ("DUPLICATE_INVESTOR_ID", duplicate_investor_ids == 0, duplicate_investor_ids),
    ("DUPLICATE_PAN_NUMBER", duplicate_pan_numbers == 0, duplicate_pan_numbers),
    ("INVALID_INVESTOR_ID", metrics["invalid_investor_id"] == 0, metrics["invalid_investor_id"]),
    ("INVALID_INVESTOR_NAME", metrics["invalid_investor_name"] == 0, metrics["invalid_investor_name"]),
    ("INVALID_EMAIL", metrics["invalid_email"] == 0, metrics["invalid_email"]),
    ("INVALID_MOBILE_NUMBER", metrics["invalid_mobile_number"] == 0, metrics["invalid_mobile_number"]),
    ("INVALID_PAN_NUMBER", metrics["invalid_pan_number"] == 0, metrics["invalid_pan_number"]),
    ("INVALID_DATE_OF_BIRTH", metrics["invalid_date_of_birth"] == 0, metrics["invalid_date_of_birth"]),
    ("INVALID_ONBOARDING_DATE", metrics["invalid_onboarding_date"] == 0, metrics["invalid_onboarding_date"]),
    ("INVALID_KYC_STATUS", metrics["invalid_kyc_status"] == 0, metrics["invalid_kyc_status"]),
    ("INVALID_INVESTOR_TYPE", metrics["invalid_investor_type"] == 0, metrics["invalid_investor_type"]),
    ("INVALID_RISK_PROFILE", metrics["invalid_risk_profile"] == 0, metrics["invalid_risk_profile"])
]


# --------------------------------------------------
# 8. CREATE REPORT DATAFRAME
# --------------------------------------------------

run_timestamp = datetime.now(timezone.utc).isoformat()

report_rows = [
    (
        rule_name,
        "PASS" if passed else "FAIL",
        int(value),
        run_timestamp
    )
    for rule_name, passed, value in checks
]

report_schema = [
    "rule_name",
    "status",
    "observed_value",
    "run_timestamp"
]

report_df = spark.createDataFrame(report_rows, report_schema)


# --------------------------------------------------
# 9. WRITE REPORT TO S3
# --------------------------------------------------

(
    report_df.coalesce(1)
    .write
    .mode("append")
    .option("header", "true")
    .csv(REPORT_PATH)
)


# --------------------------------------------------
# 10. LOG RESULTS
# --------------------------------------------------

passed_rules = sum(1 for _, passed, _ in checks if passed)
failed_rules = len(checks) - passed_rules

print("====================================")
print("INVESTOR DATA QUALITY REPORT")
print("====================================")
print("Total Records:", total_records)
print("Total Rules:", len(checks))
print("Passed Rules:", passed_rules)
print("Failed Rules:", failed_rules)

for rule_name, passed, value in checks:
    print(
        f"{rule_name}: "
        f"{'PASS' if passed else 'FAIL'} "
        f"(Observed value: {value})"
    )

print("Report S3 Path:", REPORT_PATH)


# --------------------------------------------------
# 11. FAIL JOB IF ANY RULE FAILS
# --------------------------------------------------

df.unpersist()

if failed_rules > 0:
    raise Exception(
        f"Investor Data Quality FAILED: {failed_rules} rule(s) failed"
    )

print("INVESTOR DATA QUALITY: ALL CHECKS PASSED")

job.commit()
