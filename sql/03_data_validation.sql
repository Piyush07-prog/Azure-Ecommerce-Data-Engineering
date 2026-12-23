-- Source database select kar rahe hain
USE ecommerce_source;

-- Saari tables ki actual row count check kar rahe hain
SELECT 'customers' AS table_name, COUNT(*) AS total_rows FROM customers
UNION ALL
SELECT 'sellers', COUNT(*) FROM sellers
UNION ALL
SELECT 'category_translation', COUNT(*) FROM category_translation
UNION ALL
SELECT 'products', COUNT(*) FROM products
UNION ALL
SELECT 'orders', COUNT(*) FROM orders
UNION ALL
SELECT 'order_items', COUNT(*) FROM order_items
UNION ALL
SELECT 'order_payments', COUNT(*) FROM order_payments
UNION ALL
SELECT 'order_reviews', COUNT(*) FROM order_reviews
UNION ALL
SELECT 'geolocation', COUNT(*) FROM geolocation;



-- Orders mein missing dates count kar rahe hain
SELECT
    SUM(order_approved_at IS NULL) AS missing_approved,
    SUM(order_delivered_carrier_date IS NULL) AS missing_carrier,
    SUM(order_delivered_customer_date IS NULL) AS missing_delivery
FROM orders;

-- Products mein missing category aur weight check kar rahe hain
SELECT
    SUM(product_category_name IS NULL) AS missing_category,
    SUM(product_weight_g IS NULL) AS missing_weight
FROM products;

-- Reviews mein missing comments check kar rahe hain
SELECT
    SUM(review_comment_title IS NULL) AS missing_title,
    SUM(review_comment_message IS NULL) AS missing_message
FROM order_reviews;



-- Original duplicate records count kar rahe hain
SELECT COUNT(*) - COUNT(DISTINCT
    geolocation_zip_code_prefix,
    geolocation_lat,
    geolocation_lng,
    geolocation_city,
    geolocation_state
) AS duplicate_records
FROM geolocation;


-- Exact text comparison se duplicates check kar rahe hain
SELECT COUNT(*) - COUNT(DISTINCT
    BINARY geolocation_zip_code_prefix,
    geolocation_lat,
    geolocation_lng,
    BINARY geolocation_city,
    BINARY geolocation_state
) AS duplicate_records
FROM geolocation;