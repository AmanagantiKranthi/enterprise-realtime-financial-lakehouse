
import sys
import logging

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    trim,
    expr
)
from pyspark.sql.types import DateType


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
logger = logging.getLogger("FolioBronzeToSilver")

logger.info("Folio Bronze-to-Silver ETL started")


# --------------------------------------------------
# 2. Source Configuration
# --------------------------------------------------

DATABASE = "financial_lakehouse_db"
SOURCE_TABLE = "folio_folio_management"

TARGET_PATH = (
    "s3://financial-lakehouse-kranthi-2026/"
    "silver/folio_management/"
)

EXPECTED_COLUMNS = [
    "folio_id",
    "investor_id",
    "amc_id",
    "scheme_id",
    "scheme_name",
    "folio_open_date",
    "holding_mode",
    "nominee_status",
    "status"
]


# --------------------------------------------------
# 3. Read Bronze Data from Glue Catalog
# --------------------------------------------------

logger.info("Reading Folio Bronze Catalog table")

dyf = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE,
    table_name=SOURCE_TABLE
)

df = dyf.toDF()

source_count = df.count()

logger.info("Source record count: %s", source_count)

if source_count == 0:
    raise Exception("Folio Bronze dataset is empty")


# --------------------------------------------------
# 4. Validate Source Schema
# --------------------------------------------------

missing_columns = [
    column
    for column in EXPECTED_COLUMNS
    if column not in df.columns
]

if missing_columns:
    raise Exception(
        f"Missing source columns: {missing_columns}"
    )

df = df.select(*EXPECTED_COLUMNS)


# --------------------------------------------------
# 5. Trim String Columns
# --------------------------------------------------

for column in EXPECTED_COLUMNS:
    df = df.withColumn(
        column,
        trim(col(column))
    )


# --------------------------------------------------
# 6. Remove CSV Header Row if Present
# --------------------------------------------------

df = df.filter(
    col("folio_id") != "folio_id"
)


# --------------------------------------------------
# 7. Remove Duplicate Folio IDs
# --------------------------------------------------

df = df.dropDuplicates(["folio_id"])


# --------------------------------------------------
# 8. Convert Folio Open Date Safely
# --------------------------------------------------

df = df.withColumn(
    "folio_open_date",
    expr("try_cast(folio_open_date AS DATE)")
)


# --------------------------------------------------
# 9. Mandatory Field Validation
# --------------------------------------------------

required_columns = [
    "folio_id",
    "investor_id",
    "amc_id",
    "scheme_id",
    "scheme_name",
    "folio_open_date",
    "holding_mode",
    "nominee_status",
    "status"
]

valid_condition = None

for column in required_columns:
    condition = (
        col(column).isNotNull()
    )

    if valid_condition is None:
        valid_condition = condition
    else:
        valid_condition = (
            valid_condition & condition
        )

df = df.filter(valid_condition)


# --------------------------------------------------
# 10. Business Rule Validation
# --------------------------------------------------

df = df.filter(
    col("holding_mode").isin("SINGLE", "JOINT")
    & col("nominee_status").isin("YES", "NO")
    & col("status").isin("ACTIVE", "INACTIVE")
)


# --------------------------------------------------
# 11. Final Data Validation
# --------------------------------------------------

final_count = df.count()

duplicate_count = (
    final_count - df.select("folio_id").distinct().count()
)

if final_count == 0:
    raise Exception("No valid Folio records found")

if duplicate_count != 0:
    raise Exception("Duplicate Folio IDs detected")

logger.info("Final valid records: %s", final_count)
logger.info("Duplicate Folio IDs: %s", duplicate_count)


# --------------------------------------------------
# 12. Write Silver Data as Parquet
# --------------------------------------------------

logger.info("Writing Folio Silver Parquet data")

(
    df.write
    .mode("overwrite")
    .format("parquet")
    .option("compression", "snappy")
    .save(TARGET_PATH)
)


# --------------------------------------------------
# 13. Job Completion
# --------------------------------------------------

logger.info("Folio Bronze-to-Silver ETL completed")

job.commit()
