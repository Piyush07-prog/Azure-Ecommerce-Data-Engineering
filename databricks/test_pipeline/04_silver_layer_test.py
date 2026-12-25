# Databricks notebook source
# Bronze se customers data read kar rahe hain
df = spark.table("ecommerce_test.bronze.customers")

display(df.limit(5))

# COMMAND ----------

from pyspark.sql.functions import col

# Total records check kar rahe hain
print("Total Records:", df.count())

# Missing customer IDs check kar rahe hain
print("NULL IDs:",
      df.filter(col("customer_id").isNull()).count())

# Duplicate customer IDs check kar rahe hain
print("Duplicate IDs:",
      df.count() - df.select("customer_id").distinct().count())

# COMMAND ----------

from pyspark.sql.functions import trim, initcap, upper

# City aur state names standardize kar rahe hain
silver_df = df.withColumn(
    "customer_city",
    initcap(trim(col("customer_city")))
)

silver_df = silver_df.withColumn(
    "customer_state",
    upper(trim(col("customer_state")))
)

display(silver_df.limit(5))

# COMMAND ----------

# Cleaned data Silver layer mein save kar rahe hain
silver_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.customers")

print("Silver Customers Table Created!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ecommerce_test.silver.customers
# MAGIC LIMIT 5;

# COMMAND ----------

from pyspark.sql.functions import col, trim, initcap, upper

# Bronze se sellers data read kar rahe hain
sellers = spark.table("ecommerce_test.bronze.sellers")

# City aur state standardize kar rahe hain
sellers = sellers.withColumn(
    "seller_city", initcap(trim(col("seller_city")))
).withColumn(
    "seller_state", upper(trim(col("seller_state")))
)

display(sellers.limit(5))

# COMMAND ----------

# Cleaned sellers data save kar rahe hain
sellers.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.sellers")

print("Total Sellers:", sellers.count())

# COMMAND ----------

products = spark.table("ecommerce_test.bronze.products")

display(products.limit(5))

# COMMAND ----------

# Incorrect column spelling correct kar rahe hain
products = products.withColumnRenamed(
    "product_name_lenght", "product_name_length"
).withColumnRenamed(
    "product_description_lenght",
    "product_description_length"
)

# COMMAND ----------

# Category translation table read kar rahe hain
categories = spark.table(
    "ecommerce_test.bronze.category_translation"
).select(
    "product_category_name",
    "product_category_name_english"
)

# Products ke saath English category join kar rahe hain
products = products.join(
    categories,
    on="product_category_name",
    how="left"
)

display(products.limit(5))

# COMMAND ----------

# Missing category values handle kar rahe hain
products = products.fillna(
    "Unknown",
    subset=[
        "product_category_name",
        "product_category_name_english"
    ]
)

# COMMAND ----------

products.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.products")

print("Total Products:", products.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     product_category_name_english,
# MAGIC     COUNT(*) AS total_products
# MAGIC FROM ecommerce_test.silver.products
# MAGIC GROUP BY product_category_name_english
# MAGIC ORDER BY total_products DESC;

# COMMAND ----------

from pyspark.sql.functions import (
    col, to_date, year, month,
    datediff, when
)

# Bronze se orders data read kar rahe hain
orders = spark.table("ecommerce_test.bronze.orders")

display(orders.limit(5))

# COMMAND ----------

# Order ki date, year aur month nikal rahe hain
orders = orders.withColumn(
    "order_date", to_date("order_purchase_timestamp")
).withColumn(
    "order_year", year("order_date")
).withColumn(
    "order_month", month("order_date")
)

# COMMAND ----------

# Delivery mein kitne din lage
orders = orders.withColumn(
    "delivery_days",
    datediff(
        "order_delivered_customer_date",
        "order_purchase_timestamp"
    )
)

# Delivery kitne din late ya early hui
orders = orders.withColumn(
    "delivery_delay_days",
    datediff(
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    )
)

# COMMAND ----------

# Delivery performance classify kar rahe hain
orders = orders.withColumn(
    "delivery_status",
    when(
        col("order_delivered_customer_date").isNull(),
        "Not Delivered"
    ).when(
        col("delivery_delay_days").isNull(),
        "Unknown"
    ).when(
        col("delivery_delay_days") > 0,
        "Late"
    ).when(
        col("delivery_delay_days") < 0,
        "Early"
    ).otherwise("On Time")
)

# COMMAND ----------

# Calculated columns check kar rahe hain
display(
    orders.select(
        "order_id",
        "order_status",
        "order_date",
        "delivery_days",
        "delivery_delay_days",
        "delivery_status"
    ).limit(10)
)

# COMMAND ----------

# Invalid negative delivery duration check kar rahe hain
print(
    "Invalid Delivery Duration:",
    orders.filter(col("delivery_days") < 0).count()
)

print("Total Orders:", orders.count())

# COMMAND ----------

# Transformed orders Silver layer mein save kar rahe hain
orders.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.orders")

print("Silver Orders Table Created!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     delivery_status,
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     ROUND(AVG(delivery_days), 2) AS avg_delivery_days
# MAGIC FROM ecommerce_test.silver.orders
# MAGIC GROUP BY delivery_status
# MAGIC ORDER BY total_orders DESC;

# COMMAND ----------

from pyspark.sql.functions import col, round

# Bronze se order items read kar rahe hain
items = spark.table("ecommerce_test.bronze.order_items")

display(items.limit(5))

# COMMAND ----------

# Product price aur shipping charge add kar rahe hain
items = items.withColumn(
    "total_item_amount",
    round(col("price") + col("freight_value"), 2)
)

display(items.limit(5))

# COMMAND ----------

# Invalid price aur freight values check kar rahe hain
print("Negative Price:",
      items.filter(col("price") < 0).count())

print("Negative Freight:",
      items.filter(col("freight_value") < 0).count())

print("Total Records:", items.count())

# COMMAND ----------

# Transformed data Silver layer mein save kar rahe hain
items.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.order_items")

print("Silver Order Items Created!")

# COMMAND ----------

from pyspark.sql.functions import trim, upper

# Bronze se payments read kar rahe hain
payments = spark.table("ecommerce_test.bronze.order_payments")

# Payment type standardize kar rahe hain
payments = payments.withColumn(
    "payment_type",
    upper(trim(col("payment_type")))
)

display(payments.limit(5))

# COMMAND ----------

# Invalid payment values check kar rahe hain
print("Negative Payments:",
      payments.filter(col("payment_value") < 0).count())

print("Negative Installments:",
      payments.filter(col("payment_installments") < 0).count())

print("Total Payments:", payments.count())

# COMMAND ----------

payments.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.order_payments")

print("Silver Order Payments Created!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     ROUND(SUM(price), 2) AS product_sales,
# MAGIC     ROUND(SUM(freight_value), 2) AS total_freight,
# MAGIC     ROUND(SUM(total_item_amount), 2) AS total_item_amount
# MAGIC FROM ecommerce_test.silver.order_items;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     payment_type,
# MAGIC     COUNT(*) AS payment_count,
# MAGIC     ROUND(SUM(payment_value), 2) AS total_payment
# MAGIC FROM ecommerce_test.silver.order_payments
# MAGIC GROUP BY payment_type
# MAGIC ORDER BY total_payment DESC;

# COMMAND ----------

from pyspark.sql.functions import col, trim, when

# Bronze se reviews read kar rahe hain
reviews = spark.table("ecommerce_test.bronze.order_reviews")

# Comments se extra spaces remove kar rahe hain
reviews = reviews.withColumn(
    "review_comment_title",
    trim(col("review_comment_title"))
).withColumn(
    "review_comment_message",
    trim(col("review_comment_message"))
)

# COMMAND ----------

# Review score ke basis par satisfaction category
reviews = reviews.withColumn(
    "satisfaction",
    when(col("review_score").between(1, 2), "Negative")
    .when(col("review_score") == 3, "Neutral")
    .when(col("review_score").between(4, 5), "Positive")
    .otherwise("Invalid")
)

display(reviews.limit(5))

# COMMAND ----------

# Invalid ratings check kar rahe hain
print("Invalid Reviews:",
      reviews.filter(col("satisfaction") == "Invalid").count())

# Silver table save kar rahe hain
reviews.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.order_reviews")

print("Total Reviews:", reviews.count())

# COMMAND ----------

from pyspark.sql.functions import initcap, upper

geo = spark.table("ecommerce_test.bronze.geolocation")

print("Before Deduplication:", geo.count())

# COMMAND ----------

# Sirf original business columns select kar rahe hain
geo = geo.select(
    "geolocation_zip_code_prefix",
    "geolocation_lat",
    "geolocation_lng",
    "geolocation_city",
    "geolocation_state"
)

# Exact duplicate records remove kar rahe hain
geo = geo.dropDuplicates()

print("After Deduplication:", geo.count())

# COMMAND ----------

# City aur state standardize kar rahe hain
geo = geo.withColumn(
    "geolocation_city",
    initcap(trim(col("geolocation_city")))
).withColumn(
    "geolocation_state",
    upper(trim(col("geolocation_state")))
)

# Standardization ke baad bane duplicates bhi remove karo
geo = geo.dropDuplicates()

# COMMAND ----------

geo.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.geolocation")

print("Final Geolocation Records:", geo.count())

# COMMAND ----------

categories = spark.table(
    "ecommerce_test.bronze.category_translation"
)

# Category names se extra spaces remove kar rahe hain
categories = categories.withColumn(
    "product_category_name",
    trim(col("product_category_name"))
).withColumn(
    "product_category_name_english",
    trim(col("product_category_name_english"))
)

categories.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_test.silver.category_translation")

print("Total Categories:", categories.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN ecommerce_test.silver;