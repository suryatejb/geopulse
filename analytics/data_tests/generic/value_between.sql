{#- Fails for every non-null value outside [min_value, max_value]. -#}
{% test value_between(model, column_name, min_value, max_value) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
    and not ({{ column_name }} between {{ min_value }} and {{ max_value }})
{% endtest %}
