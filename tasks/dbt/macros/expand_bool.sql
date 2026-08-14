{#
  expand_bool(col)
  Converts a boolean column to a display string: TRUE → 'Yes', FALSE → 'No', NULL → 'Unknown'.
#}
{% macro expand_bool(col) -%}
    CASE
        WHEN {{ col }}       THEN 'Yes'
        WHEN NOT {{ col }}   THEN 'No'
        ELSE                      'Unknown'
    END
{%- endmacro %}
