{% macro safe_cast_float(column_name) %}
    CAST({{column_name}} AS FLOAT)
{% endmacro %}