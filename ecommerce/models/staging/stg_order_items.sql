{{ config(materialized='view') }}

SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    price,
    freight_value,
    total_item_amount

FROM {{ source('silver', 'order_items') }}

WHERE order_id NOT LIKE 'TEST%'