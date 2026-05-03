{{ config(materialized='view') }}

-- Bronze: accounts.csv read directly via DuckDB native reader.
-- Cast UUID-inferred id columns to VARCHAR.

SELECT
    * REPLACE (
        CAST(account_id   AS VARCHAR) AS account_id,
        CAST(customer_ref AS VARCHAR) AS customer_ref
    ),
    CURRENT_TIMESTAMP AS ingestion_timestamp
FROM read_csv_auto('{{ env_var("ACCOUNTS_PATH", "/data/input/accounts.csv") }}', header=true)
