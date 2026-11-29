# Athena SQL

This folder contains Athena SQL used to validate and report on the current batch-oriented lakehouse MVP.

## Prerequisites

- AWS Glue Data Catalog database: `financial_lakehouse_db`
- The Bronze / Silver / Gold tables described in the root README must already exist.
- The validated portfolio summary tables use the corrected `_v2` outputs:
  - `gold_scheme_aum_summary_v2`
  - `gold_amc_aum_summary_v2`

## Scripts

| File | Purpose |
|---|---|
| [01_portfolio_aum_reconciliation.sql](athena/01_portfolio_aum_reconciliation.sql) | Reconcile investor, scheme, AMC, and dashboard AUM totals |
| [02_position_coverage_validation.sql](athena/02_position_coverage_validation.sql) | Reconcile source positions against valid holdings and exception positions |
| [03_amc_aum_reporting.sql](athena/03_amc_aum_reporting.sql) | Report AUM by AMC |
| [04_scheme_aum_reporting.sql](athena/04_scheme_aum_reporting.sql) | Report AUM by AMC and scheme |
| [05_reconciliation_exception_reporting.sql](athena/05_reconciliation_exception_reporting.sql) | Break down exception positions by AMC and exception type |

## How to run

1. Open Amazon Athena in the AWS Region where the Glue Data Catalog database is available.
2. Select `financial_lakehouse_db`.
3. Open one SQL file and run the query.
4. Review the query output against the expected results documented in the root README and architecture documentation.

These are validation and reporting queries for the already-created Gold tables. They are not CTAS build scripts and should not be used to recreate tables.

## Important interpretation notes

- The portfolio valuation is synthetic and uses the as-of NAV rule documented in the root README.
- The model has no opening-unit balances; negative net-unit positions remain reconciliation exceptions.
- Exception positions are position groups, not transaction counts.
- The `_v2` AMC / scheme summary tables are the corrected outputs used for AUM reporting.
