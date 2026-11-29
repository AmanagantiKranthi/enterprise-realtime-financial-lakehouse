# Architecture Documentation

This folder documents the **implemented batch-oriented AWS lakehouse MVP** and the simplified portfolio valuation / reconciliation logic.

> **Scope boundary:** The diagrams describe the current project run. AWS DMS CDC, streaming ingestion, Apache Iceberg, Step Functions, EventBridge, Redshift, Lake Formation, Terraform, and CI/CD are roadmap items unless explicitly marked as implemented in the root README.

## Architecture assets

| File | Purpose |
|---|---|
| [aws_batch_lakehouse_architecture.mmd](aws_batch_lakehouse_architecture.mmd) | End-to-end AWS services and implemented data movement |
| [medallion_data_flow.mmd](medallion_data_flow.mmd) | Bronze, Silver, Gold, and data-quality/reporting responsibilities |
| [portfolio_valuation_reconciliation.mmd](portfolio_valuation_reconciliation.mmd) | As-of NAV unit calculation, valid holdings, and exception classification |

## AWS batch lakehouse architecture preview

The following diagram shows the currently implemented batch flow. It does not depict DMS CDC, streaming ingestion, or event-driven orchestration.

```mermaid
flowchart TD
    subgraph LOCAL["Local development and synthetic sources"]
        A1["generate_data.py<br/>10,000 transactions"]
        A2["generate_folio_data.py<br/>12,000 folios"]
        A3["generate_nav_data.py<br/>5,220 NAV rows"]
        A4["Investor onboarding CSV<br/>10,000 synthetic investors"]
    end

    subgraph S3["Amazon S3 data lake"]
        B["BRONZE<br/>CSV source data"]
        C["SILVER<br/>Curated Parquet"]
        D["GOLD<br/>Athena CTAS Parquet"]
        Q["QUARANTINE PREFIX<br/>Glue data-quality reports"]
        R["Athena query results<br/>CSV exports"]
    end

    subgraph GLUE["AWS Glue"]
        E1["Glue ETL jobs<br/>PySpark batch transformations"]
        E2["Glue Crawlers"]
        E3["Glue Data Quality jobs<br/>13 configured checks per dataset"]
        E4[("Glue Data Catalog<br/>financial_lakehouse_db")]
    end

    subgraph ANALYTICS["Analytics and reporting"]
        F["Amazon Athena<br/>SQL validation and CTAS"]
        G["Power BI Desktop<br/>Imported CSV datasets"]
    end

    A1 --> B
    A2 --> B
    A3 --> B
    A4 --> B
    B --> E1
    E1 --> C
    C --> E2
    E2 --> E4
    E4 --> F
    C --> E3
    E3 --> Q
    F --> D
    D --> F
    F --> R
    R --> G

    classDef storage fill:#e8f1ff,stroke:#3973ac,color:#142b45
    classDef process fill:#f1ecff,stroke:#7654a6,color:#24163d
    classDef analytics fill:#e8f6ed,stroke:#3b8c58,color:#173b25
    class B,C,D,Q,R storage
    class E1,E2,E3,E4 process
    class F,G analytics
```

## Implemented AWS components

- **Amazon S3:** raw Bronze CSV, curated Silver Parquet, Gold analytical Parquet, and data-quality reports.
- **AWS Glue ETL:** PySpark batch transformations for transactions, investor onboarding, folio master, and NAV history.
- **AWS Glue Crawlers / Data Catalog:** schema discovery and table metadata for Athena.
- **AWS Glue Data Quality jobs:** validation checks and reports; these jobs validate and report rather than automatically repairing every record.
- **Amazon Athena:** SQL validation, CTAS Gold datasets, portfolio valuation, reconciliation, and CSV export.
- **Power BI Desktop:** imported CSV-based reporting across Portfolio Overview and Reconciliation Analysis pages.

## Data domains and current sample volumes

| Domain | Records |
|---|---:|
| Financial transactions | 10,000 |
| Investor onboarding | 10,000 |
| Folio master | 12,000 |
| NAV history | 5,220 |
| AMC identifiers | 4 |
| Scheme identifiers | 5 |
| AMC–scheme combinations | 20 |

All source data and financial values are synthetic.

## Portfolio valuation rule

For each eligible successful transaction, the calculation uses the latest NAV available on or before the transaction date:

`transaction_units = amount_inr / as_of_nav`

- Successful PURCHASE adds units.
- Successful REDEMPTION subtracts units.
- FAILED and PENDING transactions are excluded.
- SWITCH is excluded from initial holdings because source / destination scheme details are not represented in the synthetic transaction model.
- No opening holdings are supplied. Negative net positions are retained as reconciliation exceptions, not silently floored to zero.

This is a simplified portfolio analytics simulation, not a production mutual-fund accounting or allotment engine.

## Validated portfolio snapshot

| Measure | Result |
|---|---:|
| Eligible successful purchase / redemption transactions | 8,910 |
| Source investor–folio–AMC–scheme positions | 6,092 |
| Positive holdings | 4,457 |
| Negative positions retained as exceptions | 1,635 |
| Redemption-only positions | 1,172 |
| Over-redemption positions | 463 |
| Investors with positive holdings | 4,155 |
| Simulated portfolio valuation | ₹211,944,527.94 |

Investor-, scheme-, AMC-, and dashboard-level AUM summaries were reconciled to the same total in the validated run.

## Storage convention

Illustrative prefixes used by the project:

- `s3://<project-bucket>/bronze/`
- `s3://<project-bucket>/silver/`
- `s3://<project-bucket>/gold/`
- `s3://<project-bucket>/quarantine/data_quality_reports/`

Replace the placeholder bucket name with the bucket used in your own AWS account. Do not commit account credentials or secrets.
