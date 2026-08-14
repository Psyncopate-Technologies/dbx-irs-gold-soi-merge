{#
  irs_bool(expr)
  Returns TRUE if the expression matches any IRS truthy string: 'X', '1', 'TRUE', 'YES', 'Y'.
  NULL and empty strings are treated as FALSE. Comparison is case-insensitive (UPPER applied).
  Used throughout staging models to normalize IRS checkbox fields into SQL booleans.
#}
{% macro irs_bool(expr) -%}
    (upper(coalesce({{ expr }}, '')) in ('X', '1', 'TRUE', 'YES', 'Y'))
{%- endmacro %}
