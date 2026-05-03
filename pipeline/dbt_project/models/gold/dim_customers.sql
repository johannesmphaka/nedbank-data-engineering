{{ config(materialized='table') }}

-- Gold: dim_customers (9 fields)
-- age_band derivation is delegated to a macro so the bands are configurable.
-- Bands live in vars.age_bands inside dbt_project.yml.

SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY customer_id) AS BIGINT) AS customer_sk,
    customer_id,
    gender,
    province,
    income_band,
    segment,
    CAST(risk_score AS INTEGER) AS risk_score,
    kyc_status,
    {{ derive_age_band('dob') }} AS age_band
FROM {{ ref('stg_customers') }}
