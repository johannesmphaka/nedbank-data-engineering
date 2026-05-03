{{ config(materialized='table') }}

-- Silver: deduplicate accounts; tolerate Stage 2 date-format and
-- NULL_REQUIRED issues. Records with null account_id are dropped here
-- (no valid identifier to load with) — they are counted in dq_report.json
-- as "rejected" rather than "flagged".

WITH deduped AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY ingestion_timestamp) AS rn
    FROM {{ ref('bronze_accounts') }}
    WHERE account_id IS NOT NULL                  -- NULL_REQUIRED: reject
)
SELECT
    account_id,
    customer_ref,
    account_type,
    account_status,
    {{ safe_date_cast('open_date') }}             AS open_date,
    product_tier,
    mobile_number,
    digital_channel,
    CAST(credit_limit AS DECIMAL(18,2))           AS credit_limit,
    CAST(current_balance AS DECIMAL(18,2))        AS current_balance,
    {{ safe_date_cast('last_activity_date') }}    AS last_activity_date,
    ingestion_timestamp
FROM deduped
WHERE rn = 1
