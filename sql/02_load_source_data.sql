-- Source database select kar rahe hain
USE ecommerce_source;

-- Customers CSV ka data table mein load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/olist_customers_dataset.csv'
INTO TABLE customers
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    @customer_state
)
SET customer_state = TRIM(TRAILING '\r' FROM @customer_state);


SELECT COUNT(*) FROM customers;
SELECT * FROM customers LIMIT 5;

SELECT
    customer_city AS city,
    customer_state AS state,
    customer_zip_code_prefix AS zip_code
FROM customers
LIMIT 10;

SELECT COUNT(*) AS total_customers
FROM customers;



-- Sellers CSV ka data load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/olist_sellers_dataset.csv'
INTO TABLE sellers
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(seller_id, seller_zip_code_prefix, seller_city, @state)
SET seller_state = TRIM(TRAILING '\r' FROM @state);


-- Product categories ki English translation load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/product_category_name_translation.csv'
INTO TABLE category_translation
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(product_category_name, @english_name)
SET product_category_name_english =
    TRIM(TRAILING '\r' FROM @english_name);


-- Products CSV ka data load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/olist_products_dataset.csv'
INTO TABLE products
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(product_id, @category, @name_len, @desc_len,
 @photos, @weight, @length, @height, @width)
SET
    product_category_name = NULLIF(@category, ''),
    product_name_lenght = NULLIF(@name_len, ''),
    product_description_lenght = NULLIF(@desc_len, ''),
    product_photos_qty = NULLIF(@photos, ''),
    product_weight_g = NULLIF(@weight, ''),
    product_length_cm = NULLIF(@length, ''),
    product_height_cm = NULLIF(@height, ''),
    product_width_cm = NULLIF(TRIM(TRAILING '\r' FROM @width), '');



SELECT COUNT(*) AS total_sellers FROM sellers;

SELECT COUNT(*) AS total_categories FROM category_translation;

SELECT COUNT(*) AS total_products FROM products;


-- Orders CSV ka data MySQL mein load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/olist_orders_dataset.csv'
INTO TABLE orders
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(order_id, customer_id, order_status,
 @purchase, @approved, @carrier, @delivered, @estimated)
SET
    order_purchase_timestamp = NULLIF(@purchase, ''),
    order_approved_at = NULLIF(@approved, ''),
    order_delivered_carrier_date = NULLIF(@carrier, ''),
    order_delivered_customer_date = NULLIF(@delivered, ''),
    order_estimated_delivery_date =
        NULLIF(TRIM(TRAILING '\r' FROM @estimated), '');


SELECT COUNT(*) FROM orders;


-- Order Items CSV ka data load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/olist_order_items_dataset.csv'
INTO TABLE order_items
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(order_id, order_item_id, product_id, seller_id,
 shipping_limit_date, price, @freight)
SET freight_value = TRIM(TRAILING '\r' FROM @freight);


SELECT COUNT(*) FROM order_items;


-- Payment details load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/olist_order_payments_dataset.csv'
INTO TABLE order_payments
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(order_id, payment_sequential, payment_type,
 payment_installments, @value)
SET payment_value = TRIM(TRAILING '\r' FROM @value);


SELECT COUNT(*) FROM order_payments;





-- Customer reviews load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/olist_order_reviews_dataset.csv'
INTO TABLE order_reviews
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
ESCAPED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(review_id, order_id, review_score,
 @title, @message, review_creation_date, @answer)
SET
    review_comment_title = NULLIF(@title, ''),
    review_comment_message = NULLIF(@message, ''),
    review_answer_timestamp =
        TRIM(TRAILING '\r' FROM @answer);


        
SELECT COUNT(*) FROM order_reviews;



-- Geographic location data load kar rahe hain
LOAD DATA INFILE 'D:/MySQL/Uploads/olist_geolocation_dataset.csv'
INTO TABLE geolocation
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
(geolocation_zip_code_prefix, geolocation_lat,
 geolocation_lng, geolocation_city, @state)
SET geolocation_state = TRIM(TRAILING '\r' FROM @state);



SELECT COUNT(*) FROM geolocation;