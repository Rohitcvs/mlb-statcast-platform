{#
    By default dbt prefixes custom schemas with the target schema (analytics_staging, analytics_marts).
    This project wants the exact names staging / intermediate / marts, so the custom name is used as-is.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
