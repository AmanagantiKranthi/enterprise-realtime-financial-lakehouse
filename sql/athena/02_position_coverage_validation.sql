-- Purpose: reconcile eligible source positions with Gold holdings and exceptions.
-- Expected validated result:
--   source_positions = 6092
--   positive_positions = valid_positions = 4457
--   negative_positions = exception_positions = 1635
--   zero_positions = 0
--   coverage_status = PASS

WITH eligible_transactions AS (
    SELECT
        t.transaction_id,
        t.investor_id,
        t.folio_id,
        t.amc_id,
        t.scheme_id,
        t.transaction_type,
        t.amount_inr,
        n.nav_value,
        ROW_NUMBER() OVER (
            PARTITION BY t.transaction_id
            ORDER BY n.nav_date DESC
        ) AS rn
    FROM financial_lakehouse_db.financial_transactions t
    JOIN financial_lakehouse_db.silver_nav_history n
        ON t.amc_id = n.amc_id
       AND t.scheme_id = n.scheme_id
       AND n.nav_date <= t.transaction_date
    WHERE t.status = 'SUCCESS'
      AND t.transaction_type IN ('PURCHASE', 'REDEMPTION')
),
position_units AS (
    SELECT
        investor_id,
        folio_id,
        amc_id,
        scheme_id,
        SUM(
            CASE
                WHEN transaction_type = 'PURCHASE'
                    THEN amount_inr / nav_value
                WHEN transaction_type = 'REDEMPTION'
                    THEN -(amount_inr / nav_value)
            END
        ) AS net_units
    FROM eligible_transactions
    WHERE rn = 1
    GROUP BY investor_id, folio_id, amc_id, scheme_id
),
source_counts AS (
    SELECT
        COUNT(*) AS source_positions,
        SUM(CASE WHEN net_units > 0 THEN 1 ELSE 0 END) AS positive_positions,
        SUM(CASE WHEN net_units < 0 THEN 1 ELSE 0 END) AS negative_positions,
        SUM(CASE WHEN net_units = 0 THEN 1 ELSE 0 END) AS zero_positions
    FROM position_units
),
gold_counts AS (
    SELECT
        (SELECT COUNT(*) FROM financial_lakehouse_db.gold_investor_portfolio_holdings) AS valid_positions,
        (SELECT COUNT(*) FROM financial_lakehouse_db.gold_portfolio_reconciliation_exceptions) AS exception_positions
)
SELECT
    s.source_positions,
    s.positive_positions,
    s.negative_positions,
    s.zero_positions,
    g.valid_positions,
    g.exception_positions,
    CASE
        WHEN s.source_positions = g.valid_positions + g.exception_positions
         AND s.positive_positions = g.valid_positions
         AND s.negative_positions = g.exception_positions
         AND s.zero_positions = 0
        THEN 'PASS'
        ELSE 'FAIL'
    END AS coverage_status
FROM source_counts s
CROSS JOIN gold_counts g;
