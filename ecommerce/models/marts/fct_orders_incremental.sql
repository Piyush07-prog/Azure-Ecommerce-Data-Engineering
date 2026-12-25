{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='merge',
        file_format='delta'
    )
}}

WITH orders AS (

    SELECT *
    FROM {{ ref('stg_orders') }}

    {% if is_incremental() %}

    WHERE last_updated >= (
        SELECT COALESCE(
            MAX(last_updated) - INTERVAL 1 DAY,
            CAST('1900-01-01' AS TIMESTAMP)
        )
        FROM {{ this }}
    )

    {% endif %}
)

SELECT
    o.order_id,

    {{ generate_surrogate_key('o.customer_id') }}
        AS customer_key,

    {{ generate_date_key('o.order_date') }}
        AS date_key,

    o.order_status,
    o.delivery_days,
    o.delivery_delay_days,
    o.delivery_status,

    i.total_items,
    i.product_sales,
    i.total_freight,
    i.order_amount,

    p.total_payment,

    o.last_updated

FROM orders o

LEFT JOIN {{ ref('int_order_items_summary') }} i
    ON o.order_id = i.order_id

LEFT JOIN {{ ref('int_order_payments_summary') }} p
    ON o.order_id = p.order_id