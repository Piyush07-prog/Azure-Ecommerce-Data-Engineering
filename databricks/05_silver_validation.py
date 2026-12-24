# Databricks notebook source
# Saari source tables ki list
tables = [
    "customers", "sellers", "products",
    "orders", "order_items", "order_payments",
    "order_reviews", "geolocation",
    "category_translation"
]

# Bronze aur Silver ke records compare kar rahe hain
for table in tables:

    bronze = spark.table(
        f"ecommerce.bronze.{table}"
    ).count()

    silver = spark.table(
        f"ecommerce.silver.{table}"
    ).count()

    print(table, bronze, silver, bronze - silver)

# COMMAND ----------

from pyspark.sql.functions import col

# Important tables ki primary keys
keys = {
    "customers": ["customer_id"],
    "sellers": ["seller_id"],
    "products": ["product_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "category_translation": ["product_category_name"]
}

# NULL aur duplicate keys check kar rahe hain
for table, columns in keys.items():

    df = spark.table(f"ecommerce.silver.{table}")

    nulls = df.count() - df.dropna(subset=columns).count()

    duplicates = (
        df.count() - df.select(*columns).distinct().count()
    )

    print(table, "NULL:", nulls, "Duplicates:", duplicates)

# COMMAND ----------

orders = spark.table("ecommerce.silver.orders")
customers = spark.table("ecommerce.silver.customers")

# Aise orders find kar rahe hain jinka customer missing hai
invalid_orders = orders.join(
    customers,
    on="customer_id",
    how="left_anti"
)

print("Invalid Orders:", invalid_orders.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     SUM(CASE WHEN delivery_days < 0
# MAGIC         THEN 1 ELSE 0 END) AS invalid_duration
# MAGIC FROM ecommerce.silver.orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_items,
# MAGIC     SUM(CASE WHEN price < 0
# MAGIC         THEN 1 ELSE 0 END) AS invalid_price,
# MAGIC     SUM(CASE WHEN freight_value < 0
# MAGIC         THEN 1 ELSE 0 END) AS invalid_freight
# MAGIC FROM ecommerce.silver.order_items;