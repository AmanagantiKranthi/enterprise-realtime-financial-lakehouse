-- Purpose: report validated portfolio AUM by AMC.
-- Expected validated total across all four AMC rows: INR 211944527.94.

SELECT
    amc_id,
    total_investors,
    total_folios,
    total_schemes,
    ROUND(total_units, 4) AS total_units,
    ROUND(total_aum_inr, 2) AS total_aum_inr
FROM financial_lakehouse_db.gold_amc_aum_summary_v2
ORDER BY total_aum_inr DESC;
