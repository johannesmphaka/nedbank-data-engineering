{{ config(materialized='table') }}

-- Gold: dim_accounts (11 fields)
-- Renames customer_ref -> customer_id (critical for Validation Query 2).

SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY account_id) AS BIGINT) AS account_sk,
    account_id,
    customer_ref AS customer_id,
    account_type,
    account_status,
    open_date,
    product_tier,
    digital_channel,
    credit_limit,
    current_balance,
    last_activity_date
FROM {{ ref('stg_accounts') }}
