USE ecommerce_source;

-- Record kab insert ya update hua, ye track karenge
ALTER TABLE orders
ADD COLUMN last_updated DATETIME(6)
DEFAULT CURRENT_TIMESTAMP(6)
ON UPDATE CURRENT_TIMESTAMP(6);


-- Naya timestamp column check kar rahe hain
SELECT order_id, order_status, last_updated
FROM orders
LIMIT 5;

-- Last successful loading ka timestamp store karenge
CREATE TABLE IF NOT EXISTS watermark_control (
    table_name VARCHAR(100) PRIMARY KEY,
    last_watermark DATETIME(6)
);


-- Current maximum timestamp save kar rahe hain
INSERT INTO watermark_control
SELECT 'orders', MAX(last_updated)
FROM orders;


SELECT * FROM watermark_control;

-- Existing customer ke liye test order create kar rahe hain
INSERT INTO orders (
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp
)
SELECT
    'TEST_ORDER_001',
    customer_id,
    'created',
    NOW()
FROM customers
LIMIT 1;


-- Watermark ke baad changed records fetch kar rahe hain
SELECT *
FROM orders
WHERE last_updated > (
    SELECT last_watermark
    FROM watermark_control
    WHERE table_name = 'orders'
);




-- Test order ka status change kar rahe hain
UPDATE orders
SET order_status = 'shipped'
WHERE order_id = 'TEST_ORDER_001';


-- Updated status aur timestamp check kar rahe hain
SELECT order_id, order_status, last_updated
FROM orders
WHERE order_id = 'TEST_ORDER_001';


-- Watermark ke baad changed records fetch kar rahe hain
SELECT order_id, order_status, last_updated
FROM orders
WHERE last_updated > (
    SELECT last_watermark
    FROM watermark_control
    WHERE table_name = 'orders'
);


-- Sirf apna test order delete kar rahe hain
DELETE FROM orders
WHERE order_id = 'TEST_ORDER_001';

SELECT COUNT(*) FROM orders;

-- Azure ki initial loading ke liye watermark reset kar rahe hain
UPDATE watermark_control
SET last_watermark = '1900-01-01 00:00:00'
WHERE table_name = 'orders';

-- Watermark verify kar rahe hain
SELECT * FROM watermark_control;


-- Initial extraction mein saare orders available hain ya nahi
SELECT COUNT(*) AS records_to_load
FROM orders
WHERE last_updated > (
    SELECT last_watermark
    FROM watermark_control
    WHERE table_name = 'orders'
);