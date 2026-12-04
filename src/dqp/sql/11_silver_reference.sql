-- Merchant master: latest delivered version of each merchant.
CREATE OR REPLACE TABLE silver.dim_merchant AS
SELECT merchant_id, merchant_name, mcc, country
FROM bronze.merchants
QUALIFY ROW_NUMBER() OVER (PARTITION BY merchant_id ORDER BY _batch_date DESC) = 1;

-- FX rates: one rate per (date, currency); a re-delivered file overrides the old value.
CREATE OR REPLACE TABLE silver.fx_rates AS
SELECT TRY_CAST(rate_date AS DATE)     AS rate_date,
       currency,
       TRY_CAST(rate_to_usd AS DOUBLE) AS rate_to_usd
FROM bronze.fx_rates
QUALIFY ROW_NUMBER() OVER (PARTITION BY rate_date, currency ORDER BY _batch_date DESC) = 1;

-- Settlements from the card network, de-duplicated (the network re-sends records).
CREATE OR REPLACE TABLE silver.settlements AS
SELECT DISTINCT
       txn_id,
       TRY_CAST(settlement_date AS DATE)          AS settlement_date,
       TRY_CAST(settled_amount AS DECIMAL(18, 2)) AS settled_amount,
       settled_currency
FROM bronze.settlements;
