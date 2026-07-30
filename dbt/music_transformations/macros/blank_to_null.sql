{% macro blank_to_null(column_name) %}
    NULLIF(TRIM({{column_name}}), '')
{% endmacro %}