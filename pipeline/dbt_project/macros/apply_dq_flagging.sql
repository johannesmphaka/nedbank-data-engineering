{#
  apply_dq_flagging()

  Returns a CASE expression assigning a dq_flag to each transaction.
  Detection is ALWAYS ON — clean data naturally produces zero flags, so this
  is safe whether Stage 1, Stage 2, or future stages with new issues. No
  config or code change is required when new data arrives.

  Note: stg_transactions inlines its own version of this CASE because it
  needs access to raw_amount / raw_currency / raw_transaction_date BEFORE
  they are coerced. This macro remains as a reference for downstream models
  that may want the same logic on already-standardised columns.

  The 6 codes (vars.valid_dq_codes):
    DUPLICATE_DEDUPED, ORPHANED_ACCOUNT, TYPE_MISMATCH, DATE_FORMAT,
    CURRENCY_VARIANT, NULL_REQUIRED.
#}
{% macro apply_dq_flagging() %}
CASE
    WHEN amount IS NULL OR transaction_id IS NULL OR account_id IS NULL
        THEN 'NULL_REQUIRED'
    WHEN TRY_CAST(amount AS DECIMAL(18,2)) IS NULL
        THEN 'TYPE_MISMATCH'
    WHEN currency IS NOT NULL
        AND LOWER(CAST(currency AS VARCHAR)) NOT IN (
            {%- for v in var('currency_variants') -%}
                '{{ v | lower }}'{% if not loop.last %}, {% endif %}
            {%- endfor -%}
        )
        THEN 'CURRENCY_VARIANT'
    WHEN TRY_CAST(transaction_date AS DATE) IS NULL
        THEN 'DATE_FORMAT'
    ELSE NULL
END
{% endmacro %}
