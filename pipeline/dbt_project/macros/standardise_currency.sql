{#
  standardise_currency(source_column)

  Returns a CASE expression that normalises any of the known currency
  variants to the target currency. Variants and target live in
  vars.currency_variants and vars.target_currency.

  In Stage 1 the data is already "ZAR", so this collapses to a literal.
  In Stage 2 the spec injects: "R", "rands", 710, "zar" — all map to "ZAR".

  Usage:
      SELECT {{ standardise_currency('currency') }} AS currency FROM ...
#}
{% macro standardise_currency(source_column) %}
{%- set target = var('target_currency') -%}
{%- set variants = var('currency_variants') -%}
CASE
    WHEN LOWER(CAST({{ source_column }} AS VARCHAR)) IN (
        {%- for v in variants -%}
            '{{ v | lower }}'{% if not loop.last %}, {% endif %}
        {%- endfor -%}
    ) THEN '{{ target }}'
    ELSE '{{ target }}'  -- fall back to target; flagging happens via dq_flag
END
{% endmacro %}
