SELECT
    order_id,
    order_item_id,
    COUNT(*) AS total_records

FROM {{ ref('stg_order_items') }}

GROUP BY order_id, order_item_id

HAVING COUNT(*) > 1
    OR order_id IS NULL
    OR order_item_id IS NULL