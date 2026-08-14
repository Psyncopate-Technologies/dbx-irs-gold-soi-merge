{#
  generate_schema_name — dbt override macro.
  Suppresses dbt's default behaviour of prefixing the target schema onto custom schema names.
  When a model declares schema='gold', this macro emits 'gold' verbatim instead of
  '<target_schema>_gold'. Required for Databricks Unity Catalog schema routing.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
