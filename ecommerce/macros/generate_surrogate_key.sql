{% macro generate_surrogate_key(column_name) %}

    SHA2(CAST({{ column_name }} AS STRING), 256)

{% endmacro %}