-- Purpose: report AUM by AMC and scheme from the corrected summary table.
-- Expected: 20 AMC-scheme combinations; total AUM INR 211944527.94.

SELECT
    amc_id,
    scheme_id,
    scheme_name,
    total_holdings,
    ROUND(total_units, 4) AS total_units,
    ROUND(scheme_aum_inr, 2) AS scheme_aum_inr
FROM financial_lakehouse_db.gold_scheme_aum_summary_v2
ORDER BY scheme_aum_inr DESC;
