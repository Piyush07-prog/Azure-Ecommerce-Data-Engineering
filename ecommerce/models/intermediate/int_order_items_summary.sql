{{ config(materialized='view') }}

SELECT
    order_id,
    COUNT(*) AS total_items,
    SUM(price) AS product_sales,
    SUM(freight_value) AS total_freight,
    SUM(total_item_amount) AS order_amount

FROM {{ ref('stg_order_items') }}

GROUP BY order_id
