-- Purpose: break down exception position groups by AMC and exception type.
-- Exception positions are grouped portfolio positions, not transaction counts.

SELECT
    amc_id,
    exception_type,
    exception_status,
    COUNT(*) AS exception_positions,
    COUNT(DISTINCT investor_id) AS affected_investors,
    COUNT(DISTINCT folio_id) AS affected_folios
FROM financial_lakehouse_db.gold_portfolio_reconciliation_exceptions
GROUP BY
    amc_id,
    exception_type,
    exception_status
ORDER BY
    amc_id,
    exception_type;
