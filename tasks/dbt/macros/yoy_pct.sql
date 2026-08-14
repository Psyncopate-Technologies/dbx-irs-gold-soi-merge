{#
  yoy_pct(current_val, previous_val, precision=2)
  Computes year-over-year percentage change:
    ((current_val - previous_val) / previous_val) * 100
  Returns NULL when previous_val is NULL or zero.
  Default precision is 2 decimal places.
#}
{% macro yoy_pct(current_val, previous_val, precision=2) %}
    CASE
        WHEN {{ previous_val }} IS NOT NULL AND {{ previous_val }} != 0
        THEN ROUND(
            (CAST({{ current_val }} AS DOUBLE) - CAST({{ previous_val }} AS DOUBLE))
            / CAST({{ previous_val }} AS DOUBLE) * 100,
            {{ precision }}
        )
        ELSE NULL
    END
{% endmacro %}
