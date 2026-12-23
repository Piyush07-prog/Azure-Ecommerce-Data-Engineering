USE ecommerce_source;

-- Customers table create kar rahe hain
CREATE TABLE IF NOT EXISTS customers (
    customer_id CHAR(32) PRIMARY KEY,
    customer_unique_id CHAR(32) NOT NULL,
    customer_zip_code_prefix CHAR(5),
    customer_city VARCHAR(100),
    customer_state CHAR(2)
);


-- Database mein available tables check kar rahe hain
SHOW TABLES;

-- Customers table ka structure check kar rahe hain
DESCRIBE customers;

-- Customers table mein total records check kar rahe hain
SELECT COUNT(*) FROM customers;


-- Sellers ki information store karne ke liye
CREATE TABLE IF NOT EXISTS sellers (
    seller_id CHAR(32) PRIMARY KEY,
    seller_zip_code_prefix CHAR(5),
    seller_city VARCHAR(100),
    seller_state CHAR(2)
);

-- Portuguese category ko English mein translate karne ke liye
CREATE TABLE IF NOT EXISTS category_translation (
    product_category_name VARCHAR(100) PRIMARY KEY,
    product_category_name_english VARCHAR(100)
);

-- Products ki information store karne ke liye
CREATE TABLE IF NOT EXISTS products (
    product_id CHAR(32) PRIMARY KEY,
    product_category_name VARCHAR(100),
    product_name_lenght INT,
    product_description_lenght INT,
    product_photos_qty INT,
    product_weight_g INT,
    product_length_cm INT,
    product_height_cm INT,
    product_width_cm INT
);


SHOW TABLES;

-- Orders ki details store karne ke liye
CREATE TABLE IF NOT EXISTS orders (
    order_id CHAR(32) PRIMARY KEY,
    customer_id CHAR(32) NOT NULL,
    order_status VARCHAR(30),
    order_purchase_timestamp DATETIME,
    order_approved_at DATETIME,
    order_delivered_carrier_date DATETIME,
    order_delivered_customer_date DATETIME,
    order_estimated_delivery_date DATETIME,

    -- Customers table ke saath relationship
    FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
);


-- Har order ke purchased products store karne ke liye
CREATE TABLE IF NOT EXISTS order_items (
    order_id CHAR(32),
    order_item_id INT,
    product_id CHAR(32) NOT NULL,
    seller_id CHAR(32) NOT NULL,
    shipping_limit_date DATETIME,
    price DECIMAL(10,2),
    freight_value DECIMAL(10,2),

    -- Composite Primary Key
    PRIMARY KEY (order_id, order_item_id),

    -- Foreign Key relationships
    FOREIGN KEY (order_id) REFERENCES orders(order_id),
    FOREIGN KEY (product_id) REFERENCES products(product_id),
    FOREIGN KEY (seller_id) REFERENCES sellers(seller_id)
);

SHOW TABLES;

-- Orders ki payment details store karne ke liye
CREATE TABLE IF NOT EXISTS order_payments (
    order_id CHAR(32),
    payment_sequential INT,
    payment_type VARCHAR(30),
    payment_installments INT,
    payment_value DECIMAL(10,2),

    -- Composite Primary Key
    PRIMARY KEY (order_id, payment_sequential),

    -- Orders table ke saath relationship
    FOREIGN KEY (order_id) REFERENCES orders(order_id)
);



-- Customers ke reviews store karne ke liye
CREATE TABLE IF NOT EXISTS order_reviews (
    review_row_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    review_id CHAR(32),
    order_id CHAR(32) NOT NULL,
    review_score INT,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date DATETIME,
    review_answer_timestamp DATETIME,

    -- Orders table ke saath relationship
    FOREIGN KEY (order_id) REFERENCES orders(order_id)
);



-- Geographic location details store karne ke liye
CREATE TABLE IF NOT EXISTS geolocation (
    geolocation_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    geolocation_zip_code_prefix CHAR(5),
    geolocation_lat DOUBLE,
    geolocation_lng DOUBLE,
    geolocation_city VARCHAR(100),
    geolocation_state CHAR(2)
);


show TABLES