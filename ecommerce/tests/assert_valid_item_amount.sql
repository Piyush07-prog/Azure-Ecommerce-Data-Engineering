SELECT
    order_id,
    order_item_id,
    price,
    freight_value,
    total_item_amount

FROM {{ ref('stg_order_items') }}

WHERE price IS NULL
   OR freight_value IS NULL
   OR total_item_amount IS NULL
   OR price < 0
   OR freight_value < 0
   OR ABS(
       total_item_amount - (price + freight_value)
   ) > 0.01