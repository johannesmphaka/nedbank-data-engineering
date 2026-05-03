{#
  derive_age_band(dob_column)

  Returns a CASE expression that maps a date-of-birth to the configured
  age band. The bands themselves live in vars.age_bands inside
  dbt_project.yml — change them there, not here.

  Usage:
      SELECT {{ derive_age_band('dob') }} AS age_band FROM stg_customers
#}
{% macro derive_age_band(dob_column) %}
{%- set bands = var('age_bands') -%}
CASE
{%- for band in bands %}
    WHEN FLOOR(DATEDIFF('day', {{ dob_column }}, CURRENT_DATE) / 365.25)
        >= {{ band.min_age }} THEN '{{ band.label }}'
{%- endfor %}
    ELSE NULL
END
{% endmacro %}
