{#
  to_pct(col)
  Converts an IRS decimal fraction (e.g. 0.75) to a percentage (e.g. 75.0)
  by multiplying by 100. Applied to public-support percentage fields on
  fact_filing_schedule_a_support.
#}
{% macro to_pct(col) -%}
    ({{ col }} * 100)
{%- endmacro %}
