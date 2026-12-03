{#
    Model contracts compare each mart's SQL with its YAML columns using an empty "select cast(null as <type>)"
    query built by this macro. dbt's default version also warns about every column declared as plain `numeric`,
    because on some warehouses (e.g. Snowflake) a bare NUMERIC means scale 0 and values get rounded.
    In PostgreSQL an unconstrained numeric keeps every digit, so the warning doesn't apply here; this
    PostgreSQL-specific override (dbt looks for postgres__ first) is the default minus that warning.
#}
{% macro postgres__get_empty_schema_sql(columns) %}
    {%- set col_err = [] -%}
    select
    {% for i in columns %}
      {%- set col = columns[i] -%}
      {%- if col['data_type'] is not defined -%}
        {%- do col_err.append(col['name']) -%}
      {%- endif -%}
      {% set col_name = adapter.quote(col['name']) if col.get('quote') else col['name'] %}
      {{ cast('null', col['data_type']) }} as {{ col_name }}{{ ", " if not loop.last }}
    {%- endfor -%}
    {%- if (col_err | length) > 0 -%}
      {{ exceptions.column_type_missing(column_names=col_err) }}
    {%- endif -%}
{% endmacro %}
