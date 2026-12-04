-- Gold fact: point-in-time customer attributes + FX conversion with fallback.
--   * customer version = the one valid at authorization time (SCD2 point-in-time join)
--   * FX rate = latest rate ON OR BEFORE the txn date (ASOF join) so a missing
--     rate falls back to the last known rate instead of dropping the row
CREATE OR REPLACE TABLE gold.fact_transactions AS
SELECT
    t.txn_id, t.txn_ts, t.txn_date, t.last_event_ts, t.status, t.channel, t.event_count,
    c.customer_sk, t.customer_id, c.risk_tier AS risk_tier_at_txn, c.country AS customer_country,
    t.merchant_id, m.mcc, m.country AS merchant_country,
    c.country <> m.country                         AS is_cross_border,
    t.amount, t.currency,
    fx.rate_to_usd                                 AS fx_rate,
    fx.rate_date                                   AS fx_rate_date,
    ROUND(t.amount * fx.rate_to_usd, 2)            AS amount_usd,
    t.first_batch_date                             AS batch_date,
    t.first_batch_date > t.txn_date                AS is_late_arrival
FROM silver.transactions t
JOIN silver.dim_customer c
  ON c.customer_id = t.customer_id AND t.txn_ts >= c.valid_from AND t.txn_ts < c.valid_to
JOIN silver.dim_merchant m ON m.merchant_id = t.merchant_id
ASOF JOIN silver.fx_rates fx
  ON fx.currency = t.currency AND t.txn_date >= fx.rate_date;

-- Daily merchant KPIs used by finance dashboards.
CREATE OR REPLACE TABLE gold.agg_daily_merchant AS
SELECT txn_date, merchant_id, mcc,
       COUNT(*)                                                   AS txn_count,
       COUNT(*) FILTER (WHERE status = 'CAPTURED')                AS captured_count,
       COUNT(*) FILTER (WHERE status = 'DECLINED')                AS declined_count,
       -- rounded: parallel floating-point SUMs are not bit-for-bit stable between runs
       ROUND(COALESCE(SUM(amount_usd) FILTER (WHERE status = 'CAPTURED'), 0), 2) AS captured_usd,
       ROUND(COALESCE(SUM(amount_usd) FILTER (WHERE status = 'REFUNDED'), 0), 2) AS refunded_usd
FROM gold.fact_transactions
GROUP BY ALL;

-- Ledger vs card-network settlement reconciliation (full outer join on txn_id).
CREATE OR REPLACE TABLE gold.settlement_recon AS
WITH ledger AS (
    SELECT txn_id, txn_date, amount, currency FROM gold.fact_transactions WHERE status = 'CAPTURED'
)
SELECT
    COALESCE(l.txn_id, s.txn_id)      AS txn_id,
    l.txn_date,
    s.settlement_date,
    l.amount                          AS ledger_amount,
    s.settled_amount,
    l.currency                        AS ledger_currency,
    s.settled_currency,
    s.settled_amount - l.amount       AS amount_diff,
    CASE
        WHEN s.txn_id IS NULL                                   THEN 'MISSING_IN_SETTLEMENT'
        WHEN l.txn_id IS NULL                                   THEN 'MISSING_IN_LEDGER'
        WHEN l.currency <> s.settled_currency                   THEN 'CURRENCY_MISMATCH'
        WHEN ABS(s.settled_amount - l.amount) > {amount_tolerance} THEN 'AMOUNT_MISMATCH'
        ELSE 'MATCHED'
    END                               AS recon_status
FROM ledger l
FULL OUTER JOIN silver.settlements s ON s.txn_id = l.txn_id;
