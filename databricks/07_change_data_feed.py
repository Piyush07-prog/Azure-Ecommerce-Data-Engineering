# Databricks notebook source
# Testing se pehle current Delta version save karo
start_version = spark.sql(
    "DESCRIBE HISTORY ecommerce.silver.orders"
).select("version").first()[0]

print("Starting Version:", start_version)

# COMMAND ----------

from pyspark.sql.functions import col, lit, current_timestamp

# Existing test order read kar rahe hain
test_order = spark.table("ecommerce.silver.orders").filter(
    col("order_id") == "TEST_ORDER_002"
)

# Naya CDF test order create kar rahe hain
test_order = test_order.withColumn(
    "order_id", lit("TEST_CDF_001")
).withColumn(
    "order_status", lit("created")
).withColumn(
    "last_updated", current_timestamp()
)

# Test record verify kar rahe hain
display(test_order.select(
    "order_id", "order_status", "last_updated"
))

# COMMAND ----------

# Duplicate test record insert hone se rok rahe hain
existing = spark.table("ecommerce.silver.orders").filter(
    col("order_id") == "TEST_CDF_001"
).count()

if existing == 0:
    test_order.write.format("delta").mode("append") \
        .saveAsTable("ecommerce.silver.orders")

    print("CDF Test Order Inserted Successfully!")
else:
    print("Test Order Already Exists!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, order_status, last_updated
# MAGIC FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_CDF_001';

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE ecommerce.silver.orders
# MAGIC SET order_status = 'shipped',
# MAGIC     last_updated = current_timestamp()
# MAGIC WHERE order_id = 'TEST_CDF_001';

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_CDF_001';

# COMMAND ----------

# CDF se saare test changes retrieve kar rahe hain
changes = spark.sql(f"""
    SELECT
        order_id,
        order_status,
        _change_type,
        _commit_version,
        _commit_timestamp
    FROM table_changes(
        'ecommerce.silver.orders',
        {start_version + 1}
    )
    WHERE order_id = 'TEST_CDF_001'
    ORDER BY _commit_version, _change_type
""")

display(changes)

# COMMAND ----------

