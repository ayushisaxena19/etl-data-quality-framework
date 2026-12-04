-- Transaction events -> one row per transaction with its CURRENT state.
--   * exact replayed events are removed
--   * lifecycle ordering: latest event wins (ties broken by lifecycle rank)
--   * txn_ts / txn_date come from the FIRST event (authorization time)
--   * first_batch_date records when we first received it (late-arrival detection)
CREATE OR REPLACE TABLE silver.transaction_events AS
SELECT DISTINCT
    txn_id,
    TRY_CAST(event_ts AS TIMESTAMP)       AS event_ts,
    TRY_CAST(customer_id AS INTEGER)      AS customer_id,
    NULLIF(TRIM(merchant_id), '')         AS merchant_id,
    TRY_CAST(amount AS DECIMAL(18, 2))    AS amount,
    UPPER(TRIM(currency))                 AS currency,
    status,
    channel,
    _batch_date                           AS batch_date
FROM bronze.transactions;

CREATE OR REPLACE TEMP TABLE txn_state AS
WITH ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY txn_id
               ORDER BY event_ts DESC,
                        CASE status WHEN 'REFUNDED' THEN 4 WHEN 'CAPTURED' THEN 3
                                    WHEN 'DECLINED' THEN 2 ELSE 1 END DESC
           ) AS rn,
           MIN(event_ts)   OVER (PARTITION BY txn_id) AS txn_ts,
           MIN(batch_date) OVER (PARTITION BY txn_id) AS first_batch_date,
           COUNT(*)        OVER (PARTITION BY txn_id) AS event_count
    FROM silver.transaction_events
)
SELECT txn_id, txn_ts, CAST(txn_ts AS DATE) AS txn_date, event_ts AS last_event_ts,
       customer_id, merchant_id, amount, currency, status, channel, first_batch_date, event_count
FROM ranked
WHERE rn = 1;

-- Validation rules -> first failing rule becomes the quarantine reason.
CREATE OR REPLACE TEMP TABLE txn_validated AS
SELECT t.*,
       CASE
           WHEN t.amount IS NULL OR t.txn_ts IS NULL                          THEN 'UNPARSEABLE_VALUE'
           WHEN t.amount <= 0                                                 THEN 'NON_POSITIVE_AMOUNT'
           WHEN t.currency NOT IN (SELECT DISTINCT currency FROM silver.fx_rates) THEN 'UNSUPPORTED_CURRENCY'
           WHEN t.merchant_id IS NULL                                         THEN 'MISSING_MERCHANT'
           WHEN m.merchant_id IS NULL                                         THEN 'UNKNOWN_MERCHANT'
           WHEN NOT EXISTS (SELECT 1 FROM silver.dim_customer c
                            WHERE c.customer_id = t.customer_id)              THEN 'UNKNOWN_CUSTOMER'
           WHEN NOT EXISTS (SELECT 1 FROM silver.dim_customer c
                            WHERE c.customer_id = t.customer_id
                              AND t.txn_ts >= c.valid_from AND t.txn_ts < c.valid_to)
                                                                              THEN 'CUSTOMER_INACTIVE_AT_TXN_TIME'
       END AS reject_reason
FROM txn_state t
LEFT JOIN silver.dim_merchant m ON m.merchant_id = t.merchant_id;

CREATE OR REPLACE TABLE silver.transactions AS
SELECT * EXCLUDE (reject_reason) FROM txn_validated WHERE reject_reason IS NULL;

CREATE OR REPLACE TABLE silver.quarantine_transactions AS
SELECT txn_id, reject_reason, first_batch_date AS batch_date,
       customer_id, merchant_id, amount, currency, status
FROM txn_validated
WHERE reject_reason IS NOT NULL;
