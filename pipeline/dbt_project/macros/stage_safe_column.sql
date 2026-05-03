{#
  Returns the column if it exists in the source relation, NULL otherwise.
  Used for fields like merchant_subcategory which are absent in Stage 1
  but present in Stage 2+. Pipeline must not fail if field is missing.
#}
{% macro stage_safe_column(column_name) %}
  {%- set bronze_relation = ref('bronze_transactions') -%}
  {%- set columns = adapter.get_columns_in_relation(bronze_relation) -%}
  {%- set column_names = columns | map(attribute='name') | list -%}
  {%- if column_name in column_names -%}
    {{ column_name }}
  {%- else -%}
    CAST(NULL AS VARCHAR)
  {%- endif -%}
{% endmacro %}
