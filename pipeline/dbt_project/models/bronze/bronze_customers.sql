{{ config(materialized='view') }}

-- Bronze: customers.csv read directly via DuckDB native reader.
-- Cast UUID-inferred id columns to VARCHAR (pyarrow can't handle UUID type).

SELECT
    * REPLACE (
        CAST(customer_id AS VARCHAR) AS customer_id
    ),
    CURRENT_TIMESTAMP AS ingestion_timestamp
FROM read_csv_auto('{{ env_var("CUSTOMERS_PATH", "/data/input/customers.csv") }}', header=true)
