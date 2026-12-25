# Databricks notebook source
from pyspark.sql.functions import current_timestamp, lit

# Landing Volume ka path
path = "/Volumes/ecommerce/landing/raw_files/"

# Saari source tables ki list
tables = [
    "customers",
    "sellers",
    "category_translation",
    "products",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "geolocation"
]

# COMMAND ----------

# Har Parquet file ko Delta table mein convert karenge
for table in tables:

    # Landing layer se data read kar rahe hain
    df = spark.read.parquet(path + table + ".parquet")

    # Technical metadata add kar rahe hain
    df = df.withColumn(
        "ingestion_timestamp", current_timestamp()
    )

    df = df.withColumn(
        "source_system", lit("MySQL")
    )

    # Bronze layer mein Delta table save kar rahe hain
    df.write.format("delta").mode("overwrite").saveAsTable(
        f"ecommerce_test.bronze.{table}"
    )

    print(f"{table} Bronze table created")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN ecommerce_test.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ecommerce_test.bronze.customers
# MAGIC LIMIT 5;

# COMMAND ----------

# Bronze tables ki row count check kar rahe hain
for table in tables:

    count = spark.table(
        f"ecommerce_test.bronze.{table}"
    ).count()

    print(table, count)

# COMMAND ----------

# Landing aur Bronze ke records compare kar rahe hain
for table in tables:

    source = spark.read.parquet(
        path + table + ".parquet"
    ).count()

    target = spark.table(
        f"ecommerce_test.bronze.{table}"
    ).count()

    status = "PASSED" if source == target else "FAILED"

    print(table, source, target, status)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL ecommerce_test.bronze.orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY ecommerce_test.bronze.orders;