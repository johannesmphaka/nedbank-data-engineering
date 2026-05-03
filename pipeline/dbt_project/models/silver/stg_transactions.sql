{{ config(materialized='table') }}

-- Silver: deduplicate transactions, flatten location, standardise currency,
-- assign dq_flag. All Stage 2 quality issues (DUPLICATE_DEDUPED, TYPE_MISMATCH,
-- DATE_FORMAT, CURRENCY_VARIANT, NULL_REQUIRED) are detected here.
-- ORPHANED_ACCOUNT is detected at the Gold layer because it requires a join.
--
-- read_json_auto returns several string fields as JSON scalars (e.g. "ZAR"
-- comes back with surrounding quotes when cast to VARCHAR). We unwrap them
-- with JSON_VALUE(_::JSON, '$') so comparisons like currency = 'ZAR' work.

WITH ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY ingestion_timestamp) AS rn
    FROM {{ ref('bronze_transactions') }}
    WHERE transaction_id IS NOT NULL
),
unwrapped AS (
    -- read_json_auto sometimes returns scalar string fields as JSON-typed
    -- (with literal quotes when cast to VARCHAR). TRIM(BOTH '"' FROM ...)
    -- strips those quotes when present and is a no-op for plain VARCHAR.
    SELECT
        transaction_id,
        account_id,
        TRIM(BOTH '"' FROM CAST(transaction_date  AS VARCHAR)) AS raw_transaction_date,
        transaction_time,
        TRIM(BOTH '"' FROM CAST(transaction_type  AS VARCHAR)) AS transaction_type,
        TRIM(BOTH '"' FROM CAST(merchant_category AS VARCHAR)) AS merchant_category,
        {{ stage_safe_column('merchant_subcategory') }}        AS merchant_subcategory,
        amount                                                  AS raw_amount,
        TRIM(BOTH '"' FROM CAST(currency          AS VARCHAR)) AS raw_currency,
        TRIM(BOTH '"' FROM CAST(channel           AS VARCHAR)) AS channel,
        location,
        ingestion_timestamp,
        rn
    FROM ranked
),
-- DQ detection is ALWAYS ON — regardless of stage. Clean data naturally
-- produces zero flags, so this is safe for any input. No env-var or code
-- change is needed when new data shape arrives. First match wins.
flagged AS (
    SELECT
        *,
        CASE
            WHEN rn > 1
                THEN 'DUPLICATE_DEDUPED'
            WHEN transaction_id IS NULL OR account_id IS NULL OR raw_amount IS NULL
                THEN 'NULL_REQUIRED'
            WHEN TRY_CAST(raw_amount AS DECIMAL(18,2)) IS NULL
                THEN 'TYPE_MISMATCH'
            WHEN raw_currency IS NOT NULL
                AND raw_currency <> 'ZAR'
                THEN 'CURRENCY_VARIANT'
            WHEN raw_transaction_date IS NOT NULL
                AND TRY_STRPTIME(raw_transaction_date, '%Y-%m-%d') IS NULL
                THEN 'DATE_FORMAT'
            ELSE NULL
        END AS dq_flag
    FROM unwrapped
)
SELECT
    transaction_id,
    account_id,
    {{ safe_date_cast('raw_transaction_date') }}    AS transaction_date,
    transaction_time,
    transaction_type,
    merchant_category,
    merchant_subcategory,
    TRY_CAST(raw_amount AS DECIMAL(18,2))            AS amount,
    {{ standardise_currency('raw_currency') }}       AS currency,
    channel,
    location.province                                 AS location_province,
    location.city                                     AS location_city,
    dq_flag,
    ingestion_timestamp
FROM flagged
WHERE rn = 1                                          -- DUPLICATE_DEDUPED: keep first
