{#
  safe_date_cast(column)

  Returns an expression that parses a date column tolerating the three formats
  Stage 2 injects into customers.dob, accounts.open_date / last_activity_date,
  and transactions.transaction_date:

    1. ISO format        "2025-03-22"
    2. Day-first format  "22/03/2025"
    3. Unix epoch        "1751752800"  (seconds since 1970-01-01)

  The first successful parse wins; otherwise NULL — the caller's dq_flag macro
  will pick that up as DATE_FORMAT.

  Usage:
      {{ safe_date_cast('dob') }} AS dob
#}
{% macro safe_date_cast(column) %}
COALESCE(
    TRY_CAST({{ column }} AS DATE),
    TRY_STRPTIME(CAST({{ column }} AS VARCHAR), '%d/%m/%Y')::DATE,
    TRY_STRPTIME(CAST({{ column }} AS VARCHAR), '%Y-%m-%d')::DATE,
    CASE
        WHEN TRY_CAST({{ column }} AS BIGINT) IS NOT NULL
            THEN to_timestamp(CAST({{ column }} AS BIGINT))::DATE
        ELSE NULL
    END
)
{% endmacro %}
