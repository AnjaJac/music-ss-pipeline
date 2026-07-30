{% macro safe_cast_number(column_name, scale=none) %}
    {% if scale %}
        CAST({{column_name}} AS NUMBER(10, {{ scale }}))
    {% else %}
        CAST({{column_name}} AS NUMBER)
    {% endif %}
{% endmacro %}