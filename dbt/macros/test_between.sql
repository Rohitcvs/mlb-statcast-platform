{#
    Generic test: every non-null value of the column lies in [min_value, max_value].
    Usage in schema.yml:
        data_tests:
          - between: {min_value: 0, max_value: 1}
#}
{% test between(model, column_name, min_value=none, max_value=none) %}
select {{ column_name }} as value_out_of_range
from {{ model }}
where {{ column_name }} is not null
  and (
      {% if min_value is not none %} {{ column_name }} < {{ min_value }} {% else %} false {% endif %}
      or
      {% if max_value is not none %} {{ column_name }} > {{ max_value }} {% else %} false {% endif %}
  )
{% endtest %}
