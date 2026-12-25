{% macro generate_date_key(column_name) %}

    CAST(
        DATE_FORMAT({{ column_name }}, 'yyyyMMdd')
        AS INT
    )

{% endmacro %}