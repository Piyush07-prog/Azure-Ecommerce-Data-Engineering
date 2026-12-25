{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        file_format='delta'
    )
}}

SELECT *
FROM {{ source('incremental_testing', 'incremental_test_source') }}

{% if is_incremental() %}

WHERE last_updated >= (
    SELECT COALESCE(
        MAX(last_updated),
        CAST('1900-01-01' AS TIMESTAMP)
    )
    FROM {{ this }}
)

{% endif %}