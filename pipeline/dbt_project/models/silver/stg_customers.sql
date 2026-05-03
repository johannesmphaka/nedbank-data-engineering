{{ config(materialized='table') }}

-- Silver: deduplicate customers, type-cast dob and risk_score.
-- Date parsing is delegated to safe_date_cast which tolerates the
-- DD/MM/YYYY and Unix epoch formats Stage 2 injects.

WITH deduped AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ingestion_timestamp) AS rn
    FROM {{ ref('bronze_customers') }}
    WHERE customer_id IS NOT NULL
)
SELECT
    customer_id,
    id_number,
    first_name,
    last_name,
    {{ safe_date_cast('dob') }}    AS dob,
    gender,
    province,
    income_band,
    segment,
    CAST(risk_score AS INTEGER)    AS risk_score,
    kyc_status,
    product_flags,
    ingestion_timestamp
FROM deduped
WHERE rn = 1
