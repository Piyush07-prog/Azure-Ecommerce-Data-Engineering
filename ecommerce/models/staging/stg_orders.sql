{{ config(materialized='view') }}

SELECT
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp,
    order_date,
    order_year,
    order_month,
    delivery_days,
    delivery_delay_days,
    delivery_status,
    last_updated

FROM {{ source('silver', 'orders') }}

WHERE order_id NOT LIKE 'TEST%'