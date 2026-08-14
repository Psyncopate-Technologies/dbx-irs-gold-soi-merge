{#
  safe_divide(numerator, denominator, precision=4)
  Returns ROUND(numerator / denominator, precision) cast to DOUBLE.
  Returns NULL when denominator is NULL or zero, avoiding division-by-zero errors.
  Default precision is 4 decimal places.
#}
{% macro safe_divide(numerator, denominator, precision=4) %}
    CASE
        WHEN {{ denominator }} IS NOT NULL AND {{ denominator }} != 0
        THEN ROUND(CAST({{ numerator }} AS DOUBLE) / CAST({{ denominator }} AS DOUBLE), {{ precision }})
        ELSE NULL
    END
{% endmacro %}
