-- Purpose: confirm investor-, scheme-, AMC-, and dashboard-level AUM agree.
-- Expected validated result:
--   investor_records = 4155
--   investor_folios = 4457
--   scheme_records = 20
--   total_holdings = 4457
--   amc_records = 4
--   all AUM values = 211944527.94
--   reconciliation_status = PASS

WITH investor_summary AS (
    SELECT
        COUNT(*) AS investor_records,
        SUM(total_folios) AS total_folios,
        ROUND(SUM(total_portfolio_value_inr), 2) AS total_aum
    FROM financial_lakehouse_db.gold_investor_portfolio_summary
),
scheme_summary AS (
    SELECT
        COUNT(*) AS scheme_records,
        SUM(total_holdings) AS total_holdings,
        ROUND(SUM(scheme_aum_inr), 2) AS total_aum
    FROM financial_lakehouse_db.gold_scheme_aum_summary_v2
),
amc_summary AS (
    SELECT
        COUNT(*) AS amc_records,
        SUM(total_folios) AS total_folios,
        ROUND(SUM(total_aum_inr), 2) AS total_aum
    FROM financial_lakehouse_db.gold_amc_aum_summary_v2
),
dashboard AS (
    SELECT
        total_investors,
        total_folios,
        total_portfolio_aum_inr
    FROM financial_lakehouse_db.gold_portfolio_dashboard_kpis
)
SELECT
    i.investor_records,
    i.total_folios AS investor_folios,
    s.scheme_records,
    s.total_holdings,
    a.amc_records,
    a.total_folios AS amc_folios,
    i.total_aum AS investor_aum,
    s.total_aum AS scheme_aum,
    a.total_aum AS amc_aum,
    d.total_portfolio_aum_inr AS dashboard_aum,
    CASE
        WHEN i.total_aum = s.total_aum
         AND i.total_aum = a.total_aum
         AND i.total_aum = d.total_portfolio_aum_inr
         AND i.total_folios = a.total_folios
         AND i.total_folios = s.total_holdings
         AND i.investor_records = d.total_investors
        THEN 'PASS'
        ELSE 'FAIL'
    END AS reconciliation_status
FROM investor_summary i
CROSS JOIN scheme_summary s
CROSS JOIN amc_summary a
CROSS JOIN dashboard d;
