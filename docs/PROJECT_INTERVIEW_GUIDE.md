# AWS Data Engineer Interview Guide

This guide is based on the current implementation documented in this repository. Use it to explain what was built, how the data moves, what was validated, and what remains on the roadmap.

> **Accuracy statement:** The current AWS implementation is a batch-oriented lakehouse MVP. Do not describe it as a completed real-time, CDC, or streaming platform. DMS CDC, Kinesis/Kafka streaming, Step Functions, EventBridge orchestration, Redshift, Lake Formation, Terraform, and CI/CD are planned enhancements, not completed components.

## 1. Project introduction — 2-minute explanation

"I built an AWS-based financial data lakehouse for a fictional mutual-fund / AMC analytics use case. The objective was to process synthetic transaction, investor, folio, and NAV datasets and create curated datasets for portfolio analytics and reconciliation.

The data is generated locally and landed in Amazon S3 Bronze as CSV. AWS Glue PySpark batch jobs clean and standardize the records and write curated Parquet datasets to Silver. Glue Crawlers register schemas in the Glue Data Catalog, and Amazon Athena is used for SQL validation and Gold-layer CTAS analytics. Data-quality jobs validate the transaction, investor, folio, and NAV datasets and write reports to S3. Finally, Athena outputs are exported as CSV and imported into a two-page Power BI report.

The sample run contains 10,000 transactions, 10,000 synthetic investors, 12,000 folios, and 5,220 NAV records. I also implemented a simplified portfolio valuation model using the latest NAV on or before each eligible transaction date. The validated run produced 4,457 positive holdings and 1,635 reconciliation exception positions. Investor-, scheme-, AMC-, and dashboard-level AUM outputs reconciled to approximately ₹21.19 crore.

The current solution is batch-oriented. CDC, streaming, orchestration, and infrastructure-as-code are the next roadmap items."

## 2. Architecture walkthrough

Explain the flow in this order:

1. **Synthetic source generation:** `generate_investor_data.py` creates the 10,000-row investor master; `generate_folio_data.py` creates folios; `generate_data.py` uses both masters to generate transactions; and `generate_nav_data.py` builds NAV history from the AMC–scheme pairs in the folio master. The generator order matters because the transaction and NAV generators consume the earlier master files. Both transaction and NAV generators use the shared snapshot boundaries in `scripts/project_config.py` (2025-11-28 through 2026-11-27), preventing transaction dates from extending beyond the generated NAV history.
2. **Amazon S3 Bronze:** Source-shaped CSV files are uploaded to Bronze prefixes. Transaction ingestion uses a date partition.
3. **AWS Glue ETL:** PySpark batch jobs read Bronze data, apply cleaning and type conversions, remove duplicates where configured, validate required fields, and write Silver Parquet.
4. **Glue Crawlers and Data Catalog:** Crawlers discover the S3 dataset schemas and create/update catalog tables in the `financial_lakehouse_db` database.
5. **Data-quality validation:** Glue-based PySpark validation jobs run 13 configured checks per dataset and write timestamped reports to the S3 quarantine / data-quality-report prefix. These jobs validate and report; they do not automatically repair every invalid record.
6. **Amazon Athena:** Athena SQL is used to validate counts and relationships, build Gold CTAS datasets, calculate holdings and valuations, and reconcile aggregate outputs.
7. **Power BI:** Athena result exports are imported into Power BI Desktop. The report has Portfolio Overview and Reconciliation Analysis pages. It is not a live DirectQuery connection to Athena.

Architecture source diagrams:
- [AWS batch lakehouse architecture](../architecture/aws_batch_lakehouse_architecture.mmd)
- [Medallion data flow](../architecture/medallion_data_flow.mmd)
- [Portfolio valuation and reconciliation](../architecture/portfolio_valuation_reconciliation.mmd)
- [Rendered architecture documentation](../architecture/README.md)

## 3. Dataset scale in the validated synthetic run

| Dataset / dimension | Count |
|---|---:|
| Financial transactions | 10,000 |
| Investor onboarding records | 10,000 |
| Folio master records | 12,000 |
| NAV history records | 5,220 |
| AMC identifiers | 4 |
| Scheme identifiers | 5 |
| AMC–scheme combinations | 20 |

These are sample-project volumes, not production benchmarks or official market statistics.

## 4. Medallion architecture

### Bronze

- Stores source-shaped synthetic CSV data in S3.
- Retains raw landing data separately from curated transformations.
- Transaction files are organized using an ingestion-date partition.

### Silver

- Uses AWS Glue / PySpark batch transformations.
- Standardizes selected identifiers.
- Converts transaction amount to `DECIMAL(18,2)` and transaction date to a date type.
- Removes duplicates and filters configured invalid / missing required fields.
- Writes curated Parquet datasets.

### Gold

- Uses Athena SQL and CTAS outputs stored in S3 as Parquet.
- Includes transaction summaries, investor analytics, portfolio holdings, portfolio valuation, scheme AUM, AMC AUM, investor summaries, dashboard KPIs, and reconciliation exceptions.

## 5. Data-quality approach

The transaction, investor onboarding, folio, and NAV validation jobs each completed with all 13 configured checks passing in the recorded run.

Examples of checks include:
- Dataset not empty.
- Duplicate identifiers.
- Null or empty required identifiers.
- Invalid transaction amounts or NAV values.
- Invalid categorical values or currency.
- Future transaction / folio / NAV dates.
- Duplicate AMC–scheme–NAV-date combinations.

Be precise in the interview: the jobs produce validation results and reports. A passing validation run is evidence for that synthetic batch, not proof that all possible future source data is valid.

## 6. Portfolio valuation and reconciliation logic

The portfolio model is intentionally simplified and its assumptions should be stated clearly.

### Eligible transactions

- Include only `SUCCESS` PURCHASE and REDEMPTION transactions.
- Exclude `FAILED` and `PENDING`.
- Exclude SWITCH from the initial holdings calculation because source- and destination-scheme details are not present in the synthetic transaction model.

### As-of NAV calculation

For each eligible transaction, select the latest NAV record for the same AMC and scheme where:

`nav_date <= transaction_date`

Then calculate:

`transaction_units = amount_inr / as_of_nav`

Successful PURCHASE adds units. Successful REDEMPTION subtracts units.

### Position classification

Aggregate units by investor, folio, AMC, and scheme:
- Positive net units are written to valid portfolio holdings.
- Negative net units are retained in the reconciliation exceptions dataset.
- Zero net units do not appear as a positive holding in the current output.

No opening-unit balances are provided in this synthetic model. Therefore, negative positions are exceptions under the model assumption; in a real account, opening holdings or other activity might explain a redemption-only / negative position.

### Validated reconciliation results

| Measure | Result |
|---|---:|
| Eligible successful PURCHASE / REDEMPTION transactions | 8,910 |
| Source investor–folio–AMC–scheme positions | 6,092 |
| Positive holdings | 4,457 |
| Negative positions retained as exceptions | 1,635 |
| Redemption-only positions | 1,172 |
| Over-redemption positions | 463 |
| Investors with positive holdings | 4,155 |
| Simulated portfolio valuation | ₹211,944,527.94 (about ₹21.19 crore) |

The validated coverage check was:

`6,092 source positions = 4,457 positive holdings + 1,635 exception positions`

Valid holdings and exception positions had no overlaps in the validated run. Investor-, scheme-, AMC-, and dashboard-level AUM totals reconciled to ₹211,944,527.94.

## 7. Common interview questions and suggested answers

### Q1. Why did you use Amazon S3 for the lake?

S3 provides the object-storage layer for the project's raw, curated, and analytical files. The project separates Bronze, Silver, Gold, and quality-report prefixes so that source data, curated data, and business outputs have distinct responsibilities.

### Q2. Why Parquet in Silver and Gold?

The source files are CSV, which are convenient for synthetic data generation and landing. Parquet is used for curated and analytical outputs because it is a columnar format suited to analytical workloads and preserves typed columns more effectively than raw CSV.

### Q3. What is the role of AWS Glue in this implementation?

Glue runs the PySpark batch transformations and crawlers. The ETL jobs create Silver Parquet datasets; crawlers discover schemas and populate the Glue Data Catalog. Separate validation jobs run configured checks and write reports.

### Q4. What does the Glue Data Catalog do here?

It stores table metadata and schemas discovered from S3 datasets. Athena uses that metadata to query the underlying data with SQL.

### Q5. Why use Athena for Gold analytics?

The current MVP stores its data in S3 and uses SQL to validate and aggregate it. Athena lets the project query cataloged S3 data and create Gold CTAS outputs without building a separate warehouse as part of this phase. Redshift is a future enhancement, not part of the current implementation.

### Q6. How did you calculate portfolio units?

For each successful purchase or redemption, I looked up the latest NAV for the same AMC and scheme on or before the transaction date. I divided the transaction amount by that NAV to get units. Purchases add units and redemptions subtract units.

### Q7. Why are there negative holdings?

The synthetic dataset does not contain opening-unit balances. If redemptions exceed modeled purchases, the aggregated units become negative. I retained those positions as reconciliation exceptions instead of silently setting them to zero. In a real system, opening balances or other activity would need to be considered before concluding that the account is invalid.

### Q8. Why did you exclude SWITCH transactions?

The source model does not contain enough source- and destination-scheme detail to correctly move units between schemes. I excluded SWITCH from the initial holdings calculation and documented it as a limitation rather than inventing a transfer rule.

### Q9. How did you validate referential integrity?

I checked that transactions joined to their investor and folio master records and that the folio's investor, AMC, and scheme relationship matched. In the corrected synthetic transaction run, all 10,000 transaction records matched the expected investor and folio records.

### Q10. Is this a real-time or CDC pipeline?

No. The current AWS implementation is batch-oriented. DMS full load / CDC, streaming ingestion, and event-driven orchestration have not yet been implemented. They are roadmap enhancements.

### Q11. Does Power BI query Athena live?

No. The current report imports CSV exports generated from Athena query results. Updated data requires refreshed exports and a Power BI data refresh / replacement process.

### Q12. What would you build next?

I would add DMS full load and CDC from relational source databases, design incremental and idempotent ingestion, add orchestration with Step Functions and EventBridge, improve operational monitoring, introduce governance with Lake Formation, and provision infrastructure with Terraform and CI/CD. These are planned improvements, not completed features.

## 8. Strong points to emphasize

- End-to-end flow across source generation, S3 landing, Glue PySpark, Catalog, Athena, and Power BI.
- Multiple connected data domains: transaction, investor, folio, and NAV.
- Explicit data-quality checks and documented validation outputs.
- Referential-integrity validation across investor, folio, and transaction data.
- As-of NAV portfolio calculations with transparent assumptions.
- Reconciliation coverage and AUM total agreement across multiple aggregation levels.
- Clear distinction between implemented functionality and roadmap.

## 9. Limitations to disclose

- Synthetic data only; not an official KFintech or AMC implementation.
- Batch processing only; no DMS CDC or streaming.
- No opening holdings, settlement, fees, exit loads, reversals, or complete switch processing.
- NAV dates are generated weekdays and do not follow official market holiday calendars.
- Power BI uses imported Athena CSV exports, not live DirectQuery.
- AWS infrastructure is not yet fully reproducible through Terraform or CI/CD.

## 10. Interview preparation checklist

- [ ] Explain the architecture without reading the README.
- [ ] Draw Bronze → Silver → Gold and explain each service.
- [ ] Explain one Glue transformation and its data types / validation logic.
- [ ] Explain how crawler and Data Catalog metadata support Athena.
- [ ] Walk through the as-of NAV calculation with one transaction example.
- [ ] Explain why the negative positions are exceptions in this simulation.
- [ ] Reconcile the 6,092 source positions to 4,457 valid holdings and 1,635 exceptions.
- [ ] State clearly that CDC, streaming, and orchestration are not implemented yet.
- [ ] Open both Power BI pages and explain the business KPIs.
