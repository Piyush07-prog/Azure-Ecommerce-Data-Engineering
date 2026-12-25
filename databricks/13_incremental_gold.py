# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ecommerce.gold.pipeline_checkpoint (
# MAGIC     pipeline_name STRING,
# MAGIC     last_processed_version BIGINT,
# MAGIC     updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

from pyspark.sql import functions as F

silver_version = spark.sql(
    "DESCRIBE HISTORY ecommerce.silver.orders"
).agg(
    F.max("version").alias("version")
).first()["version"]

print("Current Silver Version:", silver_version)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS mismatched_orders
# MAGIC FROM ecommerce.silver.orders s
# MAGIC FULL OUTER JOIN ecommerce.gold.fact_orders g
# MAGIC     ON s.order_id = g.order_id
# MAGIC WHERE COALESCE(s.order_id, g.order_id)
# MAGIC       NOT LIKE 'TEST%'
# MAGIC AND (
# MAGIC     s.order_id IS NULL
# MAGIC     OR g.order_id IS NULL
# MAGIC     OR NOT (s.order_status <=> g.order_status)
# MAGIC     OR NOT (s.delivery_days <=> g.delivery_days)
# MAGIC     OR NOT (
# MAGIC         s.delivery_delay_days <=> g.delivery_delay_days
# MAGIC     )
# MAGIC     OR NOT (
# MAGIC         s.delivery_status <=> g.delivery_status
# MAGIC     )
# MAGIC );

# COMMAND ----------

spark.sql(f"""
    MERGE INTO ecommerce.gold.pipeline_checkpoint t

    USING (
        SELECT
            'silver_orders_to_gold' AS pipeline_name,
            {silver_version} AS last_processed_version,
            current_timestamp() AS updated_at
    ) s

    ON t.pipeline_name = s.pipeline_name

    WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce.gold.pipeline_checkpoint;

# COMMAND ----------

last_version = spark.table(
    "ecommerce.gold.pipeline_checkpoint"
).filter(
    F.col("pipeline_name") == "silver_orders_to_gold"
).select(
    "last_processed_version"
).first()[0]

latest_version = spark.sql(
    "DESCRIBE HISTORY ecommerce.silver.orders"
).agg(
    F.max("version")
).first()[0]

print("Last Processed Version:", last_version)
print("Latest Silver Version:", latest_version)

# COMMAND ----------

if latest_version > last_version:

    changes = spark.sql(f"""
        SELECT *
        FROM table_changes(
            'ecommerce.silver.orders',
            {last_version + 1},
            {latest_version}
        )
    """)

    display(changes)

else:
    print("No new Silver changes found")

# COMMAND ----------

from pyspark.sql import functions as F

test_order = spark.table(
    "ecommerce.silver.orders"
).filter(
    (F.col("order_status") == "delivered") &
    (F.col("delivery_status") == "Early") &
    (~F.col("order_id").startswith("TEST"))
).orderBy("order_id").first()

test_order_id = test_order["order_id"]
original_delay = test_order["delivery_delay_days"]
original_date = test_order["order_estimated_delivery_date"]

print("Testing Order:", test_order_id)
print("Original Delay:", original_delay)
print("Original Estimated Date:", original_date)

# COMMAND ----------

spark.sql(f"""
    UPDATE ecommerce.silver.orders
    SET order_estimated_delivery_date =
            date_sub(order_delivered_customer_date, 2),
        delivery_delay_days = 2,
        delivery_status = 'Late'
    WHERE order_id = '{test_order_id}'
""")

# COMMAND ----------

last_version = spark.table(
    "ecommerce.gold.pipeline_checkpoint"
).filter(
    F.col("pipeline_name") == "silver_orders_to_gold"
).select("last_processed_version").first()[0]

latest_version = spark.sql(
    "DESCRIBE HISTORY ecommerce.silver.orders"
).agg(F.max("version")).first()[0]

changes = spark.sql(f"""
    SELECT *
    FROM table_changes(
        'ecommerce.silver.orders',
        {last_version + 1},
        {latest_version}
    )
""")

affected_orders = changes.select(
    "order_id"
).filter(
    ~F.col("order_id").startswith("TEST")
).distinct()

display(affected_orders)

# COMMAND ----------

orders = spark.sql(f"""
    SELECT *
    FROM ecommerce.silver.orders
    VERSION AS OF {latest_version}
""").join(
    affected_orders,
    "order_id",
    "inner"
)

items = spark.table(
    "ecommerce.silver.order_items"
).join(affected_orders, "order_id", "inner")

payments = spark.table(
    "ecommerce.silver.order_payments"
).join(affected_orders, "order_id", "inner")

# COMMAND ----------

item_summary = items.groupBy("order_id").agg(
    F.sum("price").alias("product_sales"),
    F.sum("freight_value").alias("total_freight"),
    F.sum("total_item_amount").alias("order_amount"),
    F.count("*").alias("total_items")
)

payment_summary = payments.groupBy("order_id").agg(
    F.sum("payment_value").alias("total_payment")
)

# COMMAND ----------

incremental_fact = orders.join(
    item_summary, "order_id", "left"
).join(
    payment_summary, "order_id", "left"
)

incremental_fact = incremental_fact.withColumn(
    "customer_key", F.sha2("customer_id", 256)
).withColumn(
    "date_key",
    F.date_format("order_date", "yyyyMMdd").cast("int")
)

incremental_fact = incremental_fact.select(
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

incremental_fact.createOrReplaceTempView(
    "incremental_fact_orders"
)

affected_orders.createOrReplaceTempView(
    "affected_order_ids"
)

display(incremental_fact)

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.gold.fact_orders AS target
# MAGIC
# MAGIC USING incremental_fact_orders AS source
# MAGIC
# MAGIC ON target.order_id = source.order_id
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC     UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.gold.fact_orders AS target
# MAGIC
# MAGIC USING (
# MAGIC     SELECT a.order_id
# MAGIC     FROM affected_order_ids a
# MAGIC
# MAGIC     LEFT ANTI JOIN incremental_fact_orders s
# MAGIC         ON a.order_id = s.order_id
# MAGIC ) AS deleted
# MAGIC
# MAGIC ON target.order_id = deleted.order_id
# MAGIC
# MAGIC WHEN MATCHED THEN DELETE;

# COMMAND ----------

display(
    spark.table("ecommerce.gold.fact_orders")
    .filter(F.col("order_id") == test_order_id)
    .select(
        "order_id",
        "delivery_delay_days",
        "delivery_status"
    )
)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE
# MAGIC ecommerce.gold.agg_delivery_performance
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC
# MAGIC     COUNT(*) AS evaluated_deliveries,
# MAGIC
# MAGIC     COUNT_IF(f.delivery_status = 'Late')
# MAGIC         AS late_deliveries,
# MAGIC
# MAGIC     COUNT_IF(f.delivery_status = 'Early')
# MAGIC         AS early_deliveries,
# MAGIC
# MAGIC     COUNT_IF(f.delivery_status = 'On Time')
# MAGIC         AS on_time_deliveries,
# MAGIC
# MAGIC     ROUND(AVG(f.delivery_days), 2)
# MAGIC         AS average_delivery_days,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             COUNT_IF(f.delivery_status = 'Late'),
# MAGIC             COUNT(*)
# MAGIC         ) * 100, 2
# MAGIC     ) AS late_delivery_rate
# MAGIC
# MAGIC FROM ecommerce.gold.fact_orders f
# MAGIC
# MAGIC JOIN ecommerce.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC WHERE f.order_status = 'delivered'
# MAGIC AND f.delivery_status IN ('Late', 'Early', 'On Time')
# MAGIC AND f.delivery_days >= 0
# MAGIC
# MAGIC GROUP BY d.year, d.month;

# COMMAND ----------

gold_order = spark.table(
    "ecommerce.gold.fact_orders"
).filter(
    F.col("order_id") == test_order_id
).first()

assert gold_order["delivery_status"] == "Late"
assert gold_order["delivery_delay_days"] == 2

print("Gold Validation Passed!")

# COMMAND ----------

spark.sql(f"""
    UPDATE ecommerce.gold.pipeline_checkpoint

    SET last_processed_version = {latest_version},
        updated_at = current_timestamp()

    WHERE pipeline_name = 'silver_orders_to_gold'
      AND last_processed_version = {last_version}
""")

display(
    spark.table("ecommerce.gold.pipeline_checkpoint")
)

# COMMAND ----------

print("Order ID:", test_order_id)
print("Original Delay:", original_delay)
print("Original Estimated Date:", original_date)

# COMMAND ----------

spark.sql("""
    UPDATE ecommerce.silver.orders
    SET order_estimated_delivery_date = :original_date,
        delivery_delay_days = :original_delay,
        delivery_status = 'Early'
    WHERE order_id = :order_id
""", args={
    "original_date": original_date,
    "original_delay": original_delay,
    "order_id": test_order_id
})

# COMMAND ----------

from pyspark.sql import functions as F

gold_order = spark.table(
    "ecommerce.gold.fact_orders"
).filter(
    F.col("order_id") == test_order_id
).first()

assert gold_order["delivery_status"] == "Early"
assert gold_order["delivery_delay_days"] == original_delay

print("Original Data Restored Successfully!")

# COMMAND ----------

from pyspark.sql import functions as F

for layer, table in [
    ("Silver", "ecommerce.silver.orders"),
    ("Gold", "ecommerce.gold.fact_orders")
]:
    print(layer)

    display(
        spark.table(table)
        .filter(F.col("order_id") == test_order_id)
        .select(
            "order_id",
            "delivery_status",
            "delivery_delay_days"
        )
    )

print("Expected Original Delay:", original_delay)

# COMMAND ----------

display(
    spark.table("ecommerce.gold.fact_orders")
    .filter(F.col("order_id") == test_order_id)
    .select(
        "order_id",
        "delivery_status",
        "delivery_delay_days"
    )
)

# COMMAND ----------

from pyspark.sql import functions as F

last_version = spark.table(
    "ecommerce.gold.pipeline_checkpoint"
).filter(
    F.col("pipeline_name") == "silver_orders_to_gold"
).select("last_processed_version").first()[0]

latest_version = spark.sql(
    "DESCRIBE HISTORY ecommerce.silver.orders"
).agg(F.max("version")).first()[0]

print("Checkpoint Version:", last_version)
print("Latest Silver Version:", latest_version)

# COMMAND ----------

if latest_version > last_version:

    changes = spark.sql(f"""
        SELECT *
        FROM table_changes(
            'ecommerce.silver.orders',
            {last_version + 1},
            {latest_version}
        )
    """)

    display(changes.filter(
        F.col("order_id") == test_order_id
    ).select(
        "order_id",
        "delivery_status",
        "delivery_delay_days",
        "_change_type",
        "_commit_version"
    ))

else:
    print("No pending CDF changes")

# COMMAND ----------

affected_orders = changes.select(
    "order_id"
).filter(
    ~F.col("order_id").startswith("TEST")
).distinct()

display(affected_orders)

# COMMAND ----------

orders = spark.sql(f"""
    SELECT *
    FROM ecommerce.silver.orders
    VERSION AS OF {latest_version}
""").join(
    affected_orders,
    "order_id",
    "inner"
)

display(orders.select(
    "order_id",
    "delivery_status",
    "delivery_delay_days"
))

# COMMAND ----------

items = spark.table(
    "ecommerce.silver.order_items"
).join(affected_orders, "order_id", "inner")

payments = spark.table(
    "ecommerce.silver.order_payments"
).join(affected_orders, "order_id", "inner")

item_summary = items.groupBy("order_id").agg(
    F.sum("price").alias("product_sales"),
    F.sum("freight_value").alias("total_freight"),
    F.sum("total_item_amount").alias("order_amount"),
    F.count("*").alias("total_items")
)

payment_summary = payments.groupBy("order_id").agg(
    F.sum("payment_value").alias("total_payment")
)

# COMMAND ----------

incremental_fact = orders.join(
    item_summary, "order_id", "left"
).join(
    payment_summary, "order_id", "left"
)

incremental_fact = incremental_fact.withColumn(
    "customer_key", F.sha2("customer_id", 256)
).withColumn(
    "date_key",
    F.date_format("order_date", "yyyyMMdd").cast("int")
)

# Target Gold table ke columns select kar rahe hain
target_columns = spark.table(
    "ecommerce.gold.fact_orders"
).columns

incremental_fact = incremental_fact.select(*target_columns)

incremental_fact.createOrReplaceTempView(
    "incremental_fact_orders"
)

affected_orders.createOrReplaceTempView(
    "affected_order_ids"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.gold.fact_orders AS target
# MAGIC USING incremental_fact_orders AS source
# MAGIC
# MAGIC ON target.order_id = source.order_id
# MAGIC
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

gold_order = spark.table(
    "ecommerce.gold.fact_orders"
).filter(
    F.col("order_id") == test_order_id
).first()

assert gold_order["delivery_status"] == "Early"
assert gold_order["delivery_delay_days"] == original_delay

print("Original Data Restored Successfully!")

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.gold.fact_orders AS target
# MAGIC
# MAGIC USING (
# MAGIC     SELECT a.order_id
# MAGIC     FROM affected_order_ids a
# MAGIC
# MAGIC     LEFT ANTI JOIN incremental_fact_orders s
# MAGIC         ON a.order_id = s.order_id
# MAGIC ) AS deleted
# MAGIC
# MAGIC ON target.order_id = deleted.order_id
# MAGIC
# MAGIC WHEN MATCHED THEN DELETE;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE
# MAGIC ecommerce.gold.agg_delivery_performance
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC
# MAGIC     COUNT(*) AS evaluated_deliveries,
# MAGIC
# MAGIC     COUNT_IF(f.delivery_status = 'Late')
# MAGIC         AS late_deliveries,
# MAGIC
# MAGIC     COUNT_IF(f.delivery_status = 'Early')
# MAGIC         AS early_deliveries,
# MAGIC
# MAGIC     COUNT_IF(f.delivery_status = 'On Time')
# MAGIC         AS on_time_deliveries,
# MAGIC
# MAGIC     ROUND(AVG(f.delivery_days), 2)
# MAGIC         AS average_delivery_days,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             COUNT_IF(f.delivery_status = 'Late'),
# MAGIC             COUNT(*)
# MAGIC         ) * 100, 2
# MAGIC     ) AS late_delivery_rate
# MAGIC
# MAGIC FROM ecommerce.gold.fact_orders f
# MAGIC
# MAGIC JOIN ecommerce.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC WHERE f.order_status = 'delivered'
# MAGIC AND f.delivery_status IN ('Late', 'Early', 'On Time')
# MAGIC AND f.delivery_days >= 0
# MAGIC
# MAGIC GROUP BY d.year, d.month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS mismatched_orders
# MAGIC FROM ecommerce.silver.orders s
# MAGIC
# MAGIC FULL OUTER JOIN ecommerce.gold.fact_orders g
# MAGIC     ON s.order_id = g.order_id
# MAGIC
# MAGIC WHERE COALESCE(s.order_id, g.order_id)
# MAGIC       NOT LIKE 'TEST%'
# MAGIC
# MAGIC AND (
# MAGIC     s.order_id IS NULL
# MAGIC     OR g.order_id IS NULL
# MAGIC     OR NOT (s.order_status <=> g.order_status)
# MAGIC     OR NOT (s.delivery_days <=> g.delivery_days)
# MAGIC     OR NOT (
# MAGIC         s.delivery_status <=> g.delivery_status
# MAGIC     )
# MAGIC     OR NOT (
# MAGIC         s.delivery_delay_days <=> g.delivery_delay_days
# MAGIC     )
# MAGIC );

# COMMAND ----------

spark.sql(f"""
    UPDATE ecommerce.gold.pipeline_checkpoint

    SET last_processed_version = {latest_version},
        updated_at = current_timestamp()

    WHERE pipeline_name = 'silver_orders_to_gold'
      AND last_processed_version = {last_version}
""")

display(
    spark.table("ecommerce.gold.pipeline_checkpoint")
)

# COMMAND ----------

checkpoint = spark.table(
    "ecommerce.gold.pipeline_checkpoint"
).filter(
    F.col("pipeline_name") == "silver_orders_to_gold"
).select("last_processed_version").first()[0]

current_version = spark.sql(
    "DESCRIBE HISTORY ecommerce.silver.orders"
).agg(F.max("version")).first()[0]

print("Checkpoint:", checkpoint)
print("Silver Version:", current_version)

if checkpoint == current_version:
    print("Pipeline Fully Synchronized!")
else:
    print("Pending Changes Available")

# COMMAND ----------

