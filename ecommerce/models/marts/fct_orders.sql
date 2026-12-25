{{ config(materialized='table') }}

SELECT
    o.order_id,

    {{ generate_surrogate_key('o.customer_id') }} AS customer_key,

    {{ generate_date_key('o.order_date') }} AS date_key,

    o.order_status,
    o.delivery_days,
    o.delivery_delay_days,
    o.delivery_status,

    i.total_items,
    i.product_sales,
    i.total_freight,
    i.order_amount,

    p.total_payment

FROM {{ ref('stg_orders') }} o

LEFT JOIN {{ ref('int_order_items_summary') }} i
    ON o.order_id = i.order_id

LEFT JOIN {{ ref('int_order_payments_summary') }} p
    ON o.order_id = p.order_id