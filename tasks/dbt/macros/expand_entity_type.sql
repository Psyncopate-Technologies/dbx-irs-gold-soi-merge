{#
  expand_entity_type(col)
  Maps IRS Schedule R Part IV entity type codes to human-readable descriptions.
    C → C Corporation | S → S Corporation | T → Trust | O → Other
  Returns NULL for unrecognized codes. Matching is case-insensitive (UPPER applied).
#}
{% macro expand_entity_type(col) %}
CASE UPPER({{ col }})
    WHEN 'C' THEN 'C Corporation'
    WHEN 'S' THEN 'S Corporation'
    WHEN 'T' THEN 'Trust'
    WHEN 'O' THEN 'Other'
    ELSE NULL
END
{% endmacro %}
