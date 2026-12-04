-- SCD Type 2 customer dimension rebuilt from the full CDC history in bronze.
--   * replayed CDC messages are removed (DISTINCT on the full payload)
--   * each I/U event opens a version; the next event (U or D) closes it
--   * a D (delete) event closes the last version and leaves no current row
--   * if two different events share a timestamp, the later operation (D > U > I) wins
--   * the surrogate key is a hash of (customer_id, valid_from): stable across reruns
CREATE OR REPLACE TABLE silver.dim_customer AS
WITH cdc AS (
    SELECT DISTINCT
        op,
        TRY_CAST(customer_id AS INTEGER)   AS customer_id,
        TRIM(full_name)                    AS full_name,
        NULLIF(LOWER(TRIM(email)), '')     AS email,
        UPPER(TRIM(country))               AS country,
        kyc_status,
        risk_tier,
        TRY_CAST(updated_at AS TIMESTAMP)  AS updated_at
    FROM bronze.customers_cdc
),
latest_per_ts AS (
    SELECT * FROM cdc
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY customer_id, updated_at
        ORDER BY CASE op WHEN 'D' THEN 3 WHEN 'U' THEN 2 ELSE 1 END DESC, full_name, risk_tier, country
    ) = 1
),
sequenced AS (
    SELECT *,
           LEAD(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at) AS next_change_at
    FROM latest_per_ts
)
SELECT
    md5(customer_id::VARCHAR || '|' || updated_at::VARCHAR)   AS customer_sk,
    customer_id, full_name, email, country, kyc_status, risk_tier,
    updated_at                                                AS valid_from,
    COALESCE(next_change_at, TIMESTAMP '9999-12-31 00:00:00') AS valid_to,
    next_change_at IS NULL                                    AS is_current
FROM sequenced
WHERE op IN ('I', 'U');
