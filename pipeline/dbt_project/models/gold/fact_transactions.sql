{{ config(materialized='table') }}

-- Gold: fact_transactions (15 fields)
-- Resolves account_sk and customer_sk via INNER JOINs.
-- ORPHANED_ACCOUNT transactions (no matching account_id in dim_accounts)
-- are QUARANTINED here — they're excluded from fact_transactions to keep
-- account_sk/customer_sk non-null and to satisfy "zero orphaned fact rows"
-- (output_schema_spec.md §8). The orphan count is captured in dq_report.json
-- by run_dbt.py reading bronze counts vs fact counts.

WITH txns AS (
    SELECT * FROM {{ ref('stg_transactions') }}
),
joined AS (
    SELECT
        t.transaction_id,
        a.account_sk,
        a.customer_id            AS resolved_customer_id,
        t.transaction_date,
        CAST(CAST(t.transaction_date AS VARCHAR) || ' ' || t.transaction_time AS TIMESTAMP)
                                  AS transaction_timestamp,
        t.transaction_type,
        t.merchant_category,
        t.merchant_subcategory,
        t.amount,
        t.currency,
        t.channel,
        t.location_province       AS province,
        t.dq_flag,
        t.ingestion_timestamp
    FROM txns t
    INNER JOIN {{ ref('dim_accounts') }} a
        ON t.account_id = a.account_id
)
SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY j.transaction_id) AS BIGINT) AS transaction_sk,
    j.transaction_id,
    j.account_sk,
    c.customer_sk,
    j.transaction_date,
    j.transaction_timestamp,
    j.transaction_type,
    j.merchant_category,
    j.merchant_subcategory,
    j.amount,
    j.currency,
    j.channel,
    j.province,
    j.dq_flag,
    j.ingestion_timestamp
FROM joined j
INNER JOIN {{ ref('dim_customers') }} c
    ON j.resolved_customer_id = c.customer_id
