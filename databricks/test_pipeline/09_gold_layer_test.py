# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_test.gold;
# MAGIC
# MAGIC SHOW SCHEMAS IN ecommerce;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN ecommerce_test.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS business_orders
# MAGIC FROM ecommerce_test.silver.orders
# MAGIC WHERE order_id NOT LIKE 'TEST%';

# COMMAND ----------

from pyspark.sql.functions import col, sha2

# Silver Customers data read kar rahe hain
customers = spark.table("ecommerce_test.silver.customers")

# Required analytical columns select kar rahe hain
dim_customers = customers.select(
    "customer_id",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state"
)

# Stable generated warehouse key bana rahe hain
dim_customers = dim_customers.withColumn(
    "customer_key",
    sha2(col("customer_id"), 256)
)

display(dim_customers.limit(5))

# COMMAND ----------

dim_customers.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_test.gold.dim_customers")

print("Customer Dimension Created!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT customer_key) AS unique_keys
# MAGIC FROM ecommerce_test.gold.dim_customers;

# COMMAND ----------

from pyspark.sql.functions import col, sha2

products = spark.table("ecommerce_test.silver.products")

# Required product attributes select kar rahe hain
dim_products = products.select(
    "product_id",
    "product_category_name",
    "product_category_name_english",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm"
)

# Surrogate key generate kar rahe hain
dim_products = dim_products.withColumn(
    "product_key",
    sha2(col("product_id"), 256)
)

dim_products.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_test.gold.dim_products")

print("Total Products:", dim_products.count())

# COMMAND ----------

sellers = spark.table("ecommerce_test.silver.sellers")

dim_sellers = sellers.select(
    "seller_id",
    "seller_zip_code_prefix",
    "seller_city",
    "seller_state"
)

# Seller surrogate key generate kar rahe hain
dim_sellers = dim_sellers.withColumn(
    "seller_key",
    sha2(col("seller_id"), 256)
)

dim_sellers.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_test.gold.dim_sellers")

print("Total Sellers:", dim_sellers.count())

# COMMAND ----------

from pyspark.sql.functions import min, max

# Synthetic test orders exclude kar rahe hain
orders = spark.table("ecommerce_test.silver.orders").filter(
    ~col("order_id").startswith("TEST")
)

# Actual business orders ki date range
display(
    orders.agg(
        min("order_date").alias("start_date"),
        max("order_date").alias("end_date")
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_test.gold.dim_date
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     CAST(date_format(full_date, 'yyyyMMdd') AS INT)
# MAGIC         AS date_key,
# MAGIC     full_date,
# MAGIC     year(full_date) AS year,
# MAGIC     month(full_date) AS month,
# MAGIC     date_format(full_date, 'MMMM') AS month_name,
# MAGIC     quarter(full_date) AS quarter,
# MAGIC     dayofmonth(full_date) AS day,
# MAGIC     date_format(full_date, 'EEEE') AS day_name,
# MAGIC     weekofyear(full_date) AS week_number,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN dayofweek(full_date) IN (1, 7)
# MAGIC         THEN 'Weekend'
# MAGIC         ELSE 'Weekday'
# MAGIC     END AS day_type
# MAGIC
# MAGIC FROM (
# MAGIC     SELECT explode(
# MAGIC         sequence(
# MAGIC             MIN(order_date),
# MAGIC             MAX(order_date),
# MAGIC             INTERVAL 1 DAY
# MAGIC         )
# MAGIC     ) AS full_date
# MAGIC     FROM ecommerce_test.silver.orders
# MAGIC     WHERE order_id NOT LIKE 'TEST%'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_test.gold.dim_date
# MAGIC ORDER BY full_date
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN ecommerce_test.gold;

# COMMAND ----------

dimensions = {
    "dim_customers": "customer_key",
    "dim_products": "product_key",
    "dim_sellers": "seller_key",
    "dim_date": "date_key"
}

for table, key in dimensions.items():

    df = spark.table(f"ecommerce_test.gold.{table}")

    total = df.count()
    unique = df.select(key).distinct().count()
    nulls = df.filter(col(key).isNull()).count()

    status = "PASSED" if total == unique and nulls == 0 else "FAILED"

    print(table, total, unique, nulls, status)

# COMMAND ----------

from pyspark.sql.functions import col

# Silver tables read kar rahe hain
items = spark.table("ecommerce_test.silver.order_items")

orders = spark.table("ecommerce_test.silver.orders").filter(
    ~col("order_id").startswith("TEST")
)

# Gold dimensions read kar rahe hain
customers = spark.table("ecommerce_test.gold.dim_customers")
products = spark.table("ecommerce_test.gold.dim_products")
sellers = spark.table("ecommerce_test.gold.dim_sellers")
dates = spark.table("ecommerce_test.gold.dim_date")

# COMMAND ----------

sales = items.join(
    orders.select(
        "order_id",
        "customer_id",
        "order_date",
        "order_status"
    ),
    on="order_id",
    how="inner"
)

display(sales.limit(5))

# COMMAND ----------

# Customer dimension
sales = sales.join(
    customers.select("customer_id", "customer_key"),
    "customer_id", "left"
)

# Product dimension
sales = sales.join(
    products.select("product_id", "product_key"),
    "product_id", "left"
)

# Seller dimension
sales = sales.join(
    sellers.select("seller_id", "seller_key"),
    "seller_id", "left"
)

# Date dimension
sales = sales.join(
    dates.select(
        col("full_date").alias("order_date"),
        "date_key"
    ),
    "order_date", "left"
)

# COMMAND ----------

fact_sales = sales.select(
    "order_id",
    "order_item_id",
    "customer_key",
    "product_key",
    "seller_key",
    "date_key",
    "order_status",
    "price",
    "freight_value",
    "total_item_amount"
)

display(fact_sales.limit(5))

# COMMAND ----------

total = fact_sales.count()

unique = fact_sales.select(
    "order_id", "order_item_id"
).distinct().count()

print("Total Records:", total)
print("Unique Records:", unique)
print("Duplicate Records:", total - unique)

assert total == items.count(), "Row count mismatch"
assert total == unique, "Duplicate fact records"

# COMMAND ----------

keys = [
    "customer_key",
    "product_key",
    "seller_key",
    "date_key"
]

for key in keys:
    missing = fact_sales.filter(col(key).isNull()).count()

    print(key, "Missing:", missing)

    assert missing == 0, f"Missing keys: {key}"

# COMMAND ----------

fact_sales.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_test.gold.fact_sales")

print("Fact Sales Table Created!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.product_category_name_english AS category,
# MAGIC     ROUND(SUM(f.price), 2) AS product_sales
# MAGIC FROM ecommerce_test.gold.fact_sales f
# MAGIC
# MAGIC JOIN ecommerce_test.gold.dim_products p
# MAGIC     ON f.product_key = p.product_key
# MAGIC
# MAGIC WHERE f.order_status = 'delivered'
# MAGIC
# MAGIC GROUP BY p.product_category_name_english
# MAGIC ORDER BY product_sales DESC
# MAGIC LIMIT 10;

# COMMAND ----------

from pyspark.sql import functions as F

items = spark.table("ecommerce_test.silver.order_items")

# Order-level sales calculate kar rahe hain
item_summary = items.groupBy("order_id").agg(
    F.sum("price").alias("product_sales"),
    F.sum("freight_value").alias("total_freight"),
    F.sum("total_item_amount").alias("order_amount"),
    F.count("*").alias("total_items")
)

display(item_summary.limit(5))

# COMMAND ----------

payments = spark.table("ecommerce_test.silver.order_payments")

payment_summary = payments.groupBy("order_id").agg(
    F.sum("payment_value").alias("total_payment")
)

display(payment_summary.limit(5))

# COMMAND ----------

orders = spark.table("ecommerce_test.silver.orders").filter(
    ~F.col("order_id").startswith("TEST")
)

fact_orders = orders.join(
    item_summary, "order_id", "left"
).join(
    payment_summary, "order_id", "left"
)

# Warehouse keys generate kar rahe hain
fact_orders = fact_orders.withColumn(
    "customer_key", F.sha2("customer_id", 256)
).withColumn(
    "date_key",
    F.date_format("order_date", "yyyyMMdd").cast("int")
)

# COMMAND ----------

fact_orders = fact_orders.select(
    "order_id",
    "customer_key",
    "date_key",
    "order_status",
    "delivery_days",
    "delivery_delay_days",
    "delivery_status",
    "total_items",
    "product_sales",
    "total_freight",
    "order_amount",
    "total_payment"
)

display(fact_orders.limit(5))

# COMMAND ----------

assert fact_orders.count() == orders.count()

assert fact_orders.count() == (
    fact_orders.select("order_id").distinct().count()
)

fact_orders.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.gold.fact_orders")

print("Total Orders:", fact_orders.count())

# COMMAND ----------

fact_payments = payments.join(
    orders.select(
        "order_id", "customer_id", "order_date"
    ),
    "order_id", "inner"
)

fact_payments = fact_payments.withColumn(
    "customer_key", F.sha2("customer_id", 256)
).withColumn(
    "date_key",
    F.date_format("order_date", "yyyyMMdd").cast("int")
)

fact_payments = fact_payments.select(
    "order_id",
    "payment_sequential",
    "customer_key",
    "date_key",
    "payment_type",
    "payment_installments",
    "payment_value"
)

# COMMAND ----------

assert fact_payments.count() == payments.count()

assert fact_payments.count() == fact_payments.select(
    "order_id", "payment_sequential"
).distinct().count()

fact_payments.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.gold.fact_payments")

print("Total Payments:", fact_payments.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     ROUND(SUM(order_amount), 2) AS total_order_amount,
# MAGIC     ROUND(AVG(order_amount), 2) AS average_order_value
# MAGIC FROM ecommerce_test.gold.fact_orders
# MAGIC WHERE order_status = 'delivered'
# MAGIC AND order_amount IS NOT NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     order_amount,
# MAGIC     total_payment,
# MAGIC     ROUND(total_payment - order_amount, 2)
# MAGIC         AS payment_difference
# MAGIC FROM ecommerce_test.gold.fact_orders
# MAGIC WHERE ABS(total_payment - order_amount) > 0.01;