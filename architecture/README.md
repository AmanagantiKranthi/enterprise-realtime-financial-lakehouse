# Architecture Documentation

This folder documents the **implemented batch-oriented AWS lakehouse MVP** and the simplified portfolio valuation / reconciliation logic.

> **Scope boundary:** The diagrams describe the current project run. This is a **hybrid implementation**: data generation and the separate Spark examples run locally; the implemented Bronze-to-Silver and analytics data path uses AWS S3, Glue, the Glue Data Catalog, and Athena; Power BI Desktop consumes Athena CSV exports locally. The local Spark examples under `src/transformations/` are not AWS Glue jobs. AWS DMS CDC, streaming ingestion, Apache Iceberg, Step Functions, EventBridge, Redshift, Lake Formation, Terraform, and CI/CD are roadmap items unless explicitly marked as implemented in the root README.

## Architecture assets

| File | Purpose |
|---|---|
| [aws_batch_lakehouse_architecture.mmd](aws_batch_lakehouse_architecture.mmd) | End-to-end AWS services and implemented data movement |
| [medallion_data_flow.mmd](medallion_data_flow.mmd) | Bronze, Silver, Gold, and data-quality/reporting responsibilities |
| [portfolio_valuation_reconciliation.mmd](portfolio_valuation_reconciliation.mmd) | As-of NAV unit calculation, valid holdings, and exception classification |

## AWS batch lakehouse architecture preview

The following diagram shows the currently implemented batch flow from locally generated synthetic source files through AWS services to local Power BI reporting. It does not depict DMS CDC, streaming ingestion, or event-driven orchestration.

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

## Medallion data flow preview

This diagram separates raw landing, curated datasets, quality reporting, and business-ready Gold outputs.

```mermaid
flowchart LR
    subgraph BRONZE["BRONZE - Raw landing"]
        T["Financial transactions\nCSV"]
        I["Investor onboarding\nCSV"]
        F["Folio master\nCSV"]
        N["NAV history\nCSV"]
    end

    subgraph SILVER["SILVER - Curated data"]
        ST["financial_transactions\nParquet"]
        SI["investor_onboarding\nParquet"]
        SF["silver_folio_management\nParquet"]
        SN["silver_nav_history\nParquet"]
    end

    subgraph QUALITY["Quality validation"]
        DQ1["Transaction DQ"]
        DQ2["Investor DQ"]
        DQ3["Folio DQ"]
        DQ4["NAV DQ"]
        QR["S3 data-quality reports"]
    end

    subgraph GOLD["GOLD - Business analytics"]
        GT["Transaction summaries"]
        GI["Investor KYC / type / risk / location / demographics"]
        GP["Portfolio holdings and valuation"]
        GA["AMC and scheme AUM"]
        GX["Portfolio reconciliation exceptions"]
        GK["Dashboard KPI summary"]
    end

    T --> ST
    I --> SI
    F --> SF
    N --> SN

    ST --> DQ1
    SI --> DQ2
    SF --> DQ3
    SN --> DQ4
    DQ1 --> QR
    DQ2 --> QR
    DQ3 --> QR
    DQ4 --> QR

    ST --> GT
    SI --> GI
    ST --> GP
    SF --> GP
    SN --> GP
    GP --> GA
    GP --> GX
    GA --> GK
    GX --> GK

    classDef bronze fill:#fff2df,stroke:#c58b35,color:#49300d
    classDef silver fill:#edf1f5,stroke:#73869a,color:#263746
    classDef gold fill:#fff8cf,stroke:#b79b28,color:#443a0b
    classDef quality fill:#fbe9ec,stroke:#b65063,color:#4b1e28
    class T,I,F,N bronze
    class ST,SI,SF,SN silver
    class GT,GI,GP,GA,GX,GK gold
    class DQ1,DQ2,DQ3,DQ4,QR quality
```

## Portfolio valuation and reconciliation preview

The valuation flow uses as-of NAV for eligible successful purchases and redemptions. Negative net-unit positions are retained as reconciliation exceptions under the no-opening-balance simulation assumption.

```mermaid
flowchart TD
    A["Silver financial_transactions"] --> C["Filter SUCCESS transactions"]
    B["Silver silver_nav_history"] --> D["Find latest NAV on or before transaction date"]
    C --> E["Keep PURCHASE and REDEMPTION"]
    D --> E
    E --> F["Calculate units = amount_inr / as_of_nav"]
    F --> G["PURCHASE: add units"]
    F --> H["REDEMPTION: subtract units"]
    G --> I["Aggregate by investor, folio, AMC, scheme"]
    H --> I

    I --> J{"Net units"}
    J -->|"Positive"| K["Gold valid holdings"]
    J -->|"Negative"| L["Gold reconciliation exceptions"]
    J -->|"Zero"| M["No position in current output"]

    K --> N["Join latest available NAV for valuation"]
    N --> O["Portfolio valuation = net units × latest NAV"]
    O --> P["Investor-wise summary"]
    O --> Q["AMC-wise AUM summary"]
    O --> R["Scheme-wise AUM summary"]
    P --> S["Portfolio dashboard KPIs"]
    Q --> S
    R --> S
    L --> T["REDEMPTION_ONLY / OVER_REDEMPTION"]
    T --> U["Exception dashboard"]

    V["FAILED / PENDING"] -. "Excluded" .-> E
    W["SWITCH"] -. "Excluded: source / destination scheme not modeled" .-> E
    X["Opening units not supplied"] -. "Assumption: no opening balance" .-> J

    classDef source fill:#e8f1ff,stroke:#3973ac,color:#142b45
    classDef calc fill:#f1ecff,stroke:#7654a6,color:#24163d
    classDef good fill:#e8f6ed,stroke:#3b8c58,color:#173b25
    classDef exception fill:#fbe9ec,stroke:#b65063,color:#4b1e28
    class A,B source
    class C,D,E,F,G,H,I,J calc
    class K,N,O,P,Q,R,S good
    class L,M,T,U exception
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
