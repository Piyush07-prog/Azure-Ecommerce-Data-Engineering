SELECT order_id

FROM {{ ref('fct_orders') }}

WHERE order_id LIKE 'TEST%'