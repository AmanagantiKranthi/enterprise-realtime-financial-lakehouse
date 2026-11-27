\# On-Premises Financial Data Lakehouse Using PySpark



\## 1. Project Overview



This project demonstrates the development of an on-premises financial data lakehouse using Apache Spark, PySpark, Docker, and Parquet.



The project simulates an Indian mutual fund transaction processing environment using synthetic financial data. It implements a Medallion Architecture consisting of Bronze, Silver, and Gold data layers.



The objective is to demonstrate data ingestion, transformation, data quality validation, business aggregation, and data reconciliation.



\## 2. Business Use Case



A fictional Asset Management Company (AMC) processes financial transactions across multiple mutual fund schemes.



The analytics team requires a structured data platform to:



\- Process financial transaction records.

\- Clean and standardize source data.

\- Validate transaction quality.

\- Generate AMC-wise business summaries.

\- Prepare analytical datasets for reporting.



All transaction records in this project are synthetically generated for learning and demonstration purposes.



\## 3. Architecture



```text

Synthetic Financial Data (CSV)

&#x20;            |

&#x20;            v

&#x20;      BRONZE LAYER

&#x20;   Raw CSV Ingestion

&#x20;   Date Partitioning

&#x20;   Manifest Metadata

&#x20;            |

&#x20;            v

&#x20;      SILVER LAYER

&#x20;     Apache PySpark

&#x20;   Data Cleaning

&#x20;   Data Type Conversion

&#x20;   Duplicate Removal

&#x20;   Data Quality Checks

&#x20;            |

&#x20;            v

&#x20;       GOLD LAYER

&#x20;   Business Aggregation

&#x20;   AMC-wise Summary

&#x20;   Transaction Reconciliation

&#x20;            |

&#x20;            v

&#x20;      Parquet Output

```



\## 4. Technology Stack



| Technology | Purpose |

|---|---|

| Python 3.12 | Programming |

| Apache Spark 4.1.1 | Distributed data processing framework |

| PySpark | Data transformations |

| Docker | Spark execution environment |

| Parquet | Columnar data storage |

| CSV | Source data format |

| Git | Version control |

| PowerShell | Project execution environment |



\## 5. Medallion Architecture



\### Bronze Layer



\- Stores raw financial transaction data.

\- Uses CSV format.

\- Organizes ingestion data using date-based partitions.

\- Maintains manifest metadata for ingestion tracking.



\### Silver Layer



\- Reads Bronze transaction data.

\- Removes duplicate transaction IDs.

\- Trims selected identifier columns.

\- Converts transaction amounts into DecimalType(18,2).

\- Converts transaction dates into date format.

\- Filters records with null values in selected required fields.

\- Stores transformed data in Parquet format.



\### Gold Layer



Creates AMC-wise transaction summaries containing:



\- Total transactions.

\- Purchase transactions.

\- Redemption transactions.

\- Switch transactions.

\- Total transaction amount in INR.



\## 6. Project Structure



```text

enterprise-realtime-financial-lakehouse/

|

|-- .gitignore

|-- README.md

|

|-- architecture/

|-- config/

|-- data/

|   |-- source/

|   |-- bronze/

|   |-- silver/

|   |-- gold/

|   |-- quarantine/

|

|-- docs/

|

|-- scripts/

|   |-- generate\_data.py

|   |-- verify\_silver.py

|   |-- validate\_silver\_quality.py

|   |-- verify\_gold.py

|

|-- sql/

|

|-- src/

|   |-- transformations/

|       |-- silver\_transform.py

|       |-- gold\_transform.py

|

|-- tests/

```



\## 7. Data Quality and Validation Results



\### Silver Layer



| Validation | Result |

|---|---:|

| Total records | 10,000 |

| Null transaction IDs | 0 |

| Null investor IDs | 0 |

| Null transaction amounts | 0 |

| Null transaction dates | 0 |

| Duplicate transaction IDs | 0 |

| Invalid transaction types | 0 |

| Invalid statuses | 0 |

| Non-positive amounts | 0 |



\### Gold Layer



| AMC | Transactions |

|---|---:|

| Bharat Growth AMC | 2,513 |

| Deccan Investment AMC | 2,485 |

| Southern Wealth AMC | 2,569 |

| India Prime AMC | 2,433 |

| \*\*Total\*\* | \*\*10,000\*\* |



\### Transaction Reconciliation



| Transaction Type | Count |

|---|---:|

| Purchase | 6,977 |

| Redemption | 2,516 |

| Switch | 507 |

| \*\*Total\*\* | \*\*10,000\*\* |



Gold reconciliation validation: PASSED.



\## 8. Execution Environment



The current implementation runs locally on Windows using Docker and Apache Spark.



Example Silver transformation execution:



```powershell

docker run --rm -v "D:\\enterprise-realtime-financial-lakehouse:/workspace" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.1-python3 /workspace/src/transformations/silver\_transform.py

```



Example Gold transformation execution:



```powershell

docker run --rm -v "D:\\enterprise-realtime-financial-lakehouse:/workspace" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.1-python3 /workspace/src/transformations/gold\_transform.py

```



\## 9. Future Enhancements



The project roadmap includes:



\- AWS S3-based data lake storage.

\- AWS Database Migration Service (DMS) for database ingestion and CDC.

\- AWS Glue for managed ETL processing.

\- Apache Iceberg for transactional lakehouse tables.

\- Amazon Athena for analytical SQL queries.

\- Amazon Redshift for data warehousing.

\- AWS Step Functions for workflow orchestration.

\- Amazon CloudWatch for monitoring.

\- AWS IAM, KMS, and Lake Formation for security and governance.

\- Terraform for infrastructure as code.

\- CI/CD automation.



\## 10. Project Status



\*\*Current milestone:\*\* On-premises local lakehouse MVP.



Bronze, Silver, and Gold transformations have been implemented and validated using synthetic financial transaction data.



AWS integration and production-grade enhancements are planned as subsequent development phases.



\---



\*This is a learning and portfolio project. The financial data is synthetic and does not represent actual investor transactions or official industry statistics.\*

