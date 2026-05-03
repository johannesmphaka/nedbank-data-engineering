{{ config(materialized='table') }}

-- Bronze: transactions.jsonl read directly via DuckDB's parallel JSON reader.
-- UUID and TIME columns are coerced to VARCHAR so pyarrow can serialise them.
-- JSON-scalar fields (currency, transaction_type, merchant_category, channel,
-- transaction_date) are unwrapped in Silver, not here, because the
-- stage_safe_column macro for merchant_subcategory needs to introspect Bronze
-- after it lands.

SELECT
    * REPLACE (
        CAST(transaction_id   AS VARCHAR) AS transaction_id,
        CAST(account_id       AS VARCHAR) AS account_id,
        CAST(transaction_time AS VARCHAR) AS transaction_time
    ),
    CURRENT_TIMESTAMP AS ingestion_timestamp
FROM read_json_auto(
    '{{ env_var("TRANSACTIONS_PATH", "/data/input/transactions.jsonl") }}',
    format='newline_delimited',
    maximum_object_size=33554432
)
