# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC ecommerce.landing.incremental_files;

# COMMAND ----------

# Incremental files verify kar rahe hain
path = "/Volumes/ecommerce/landing/incremental_files/"

display(dbutils.fs.ls(path))

# COMMAND ----------

incremental = spark.read.parquet(path)

display(incremental.select(
    "order_id",
    "order_status",
    "last_updated"
))

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

# Incremental records mein metadata add kar rahe hain
bronze_inc = incremental.withColumn(
    "ingestion_timestamp", current_timestamp()
).withColumn(
    "source_system", lit("MySQL")
)

# Incremental history Bronze mein store kar rahe hain
bronze_inc.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce.bronze.orders_incremental")

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

# Har order ka latest version identify kar rahe hain
window = Window.partitionBy("order_id").orderBy(
    col("last_updated").desc()
)

latest = bronze_inc.withColumn(
    "rn", row_number().over(window)
).filter(
    col("rn") == 1
).drop("rn")

display(latest.select(
    "order_id", "order_status", "last_updated"
))

# COMMAND ----------

from pyspark.sql.functions import (
    to_date, year, month, datediff, when
)

latest = latest.withColumn(
    "order_date", to_date("order_purchase_timestamp")
).withColumn(
    "order_year", year("order_date")
).withColumn(
    "order_month", month("order_date")
).withColumn(
    "delivery_days",
    datediff(
        "order_delivered_customer_date",
        "order_purchase_timestamp"
    )
).withColumn(
    "delivery_delay_days",
    datediff(
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    )
)

latest = latest.withColumn(
    "delivery_status",
    when(col("order_delivered_customer_date").isNull(),
         "Not Delivered")
    .when(col("delivery_delay_days").isNull(), "Unknown")
    .when(col("delivery_delay_days") > 0, "Late")
    .when(col("delivery_delay_days") < 0, "Early")
    .otherwise("On Time")
)

# COMMAND ----------

# SQL MERGE ke liye temporary view bana rahe hain
latest.createOrReplaceTempView("incremental_orders")

# COMMAND ----------

bronze_inc.printSchema()

# COMMAND ----------

display(bronze_inc.select(
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
))

# COMMAND ----------

from pyspark.sql.functions import col

# Incorrect datatype wale columns
date_columns = [
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

# Silver table ka correct schema
schema = spark.table("ecommerce.silver.orders").schema

# Datatype correct kar rahe hain
for column in date_columns:
    bronze_inc = bronze_inc.withColumn(
        column,
        col(column).cast("string").cast(schema[column].dataType)
    )

bronze_inc.printSchema()

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

# Latest order version select kar rahe hain
window = Window.partitionBy("order_id").orderBy(
    col("last_updated").desc()
)

latest = bronze_inc.withColumn(
    "rn", row_number().over(window)
).filter(col("rn") == 1).drop("rn")

display(latest)

# COMMAND ----------

from pyspark.sql.functions import (
    to_date, year, month, datediff, when
)

# Date related columns create kar rahe hain
latest = latest.withColumn(
    "order_date", to_date("order_purchase_timestamp")
).withColumn(
    "order_year", year("order_date")
).withColumn(
    "order_month", month("order_date")
).withColumn(
    "delivery_days",
    datediff(
        "order_delivered_customer_date",
        "order_purchase_timestamp"
    )
).withColumn(
    "delivery_delay_days",
    datediff(
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    )
)

# Delivery status calculate kar rahe hain
latest = latest.withColumn(
    "delivery_status",
    when(col("order_delivered_customer_date").isNull(),
         "Not Delivered")
    .when(col("delivery_delay_days").isNull(), "Unknown")
    .when(col("delivery_delay_days") > 0, "Late")
    .when(col("delivery_delay_days") < 0, "Early")
    .otherwise("On Time")
)

display(latest)

# COMMAND ----------

latest.createOrReplaceTempView("incremental_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.silver.orders AS target
# MAGIC USING incremental_orders AS source
# MAGIC ON target.order_id = source.order_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND source.last_updated > target.last_updated
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     order_status,
# MAGIC     delivery_days,
# MAGIC     delivery_status
# MAGIC FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_ORDER_002';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM ecommerce.silver.orders;

# COMMAND ----------

from pyspark.sql.functions import col

path = "/Volumes/ecommerce/landing/incremental_files/"

files = sorted(
    f.path for f in dbutils.fs.ls(path)
    if f.name.endswith(".parquet")
)

incremental = spark.read.parquet(files[-1])

display(incremental)

# COMMAND ----------

# Original Bronze Orders ka schema
schema = spark.table("ecommerce.bronze.orders").schema

# Incoming data ke types align kar rahe hain
for field in schema:
    if field.name in incremental.columns:
        incremental = incremental.withColumn(
            field.name,
            col(field.name).cast("string").cast(field.dataType)
        )

incremental.printSchema()

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

bronze_inc = incremental.withColumn(
    "ingestion_timestamp", current_timestamp()
).withColumn(
    "source_system", lit("MySQL")
)

# COMMAND ----------

from pyspark.sql.functions import (
    to_date, year, month, datediff, when
)

latest = bronze_inc.withColumn(
    "order_date", to_date("order_purchase_timestamp")
).withColumn(
    "order_year", year("order_date")
).withColumn(
    "order_month", month("order_date")
).withColumn(
    "delivery_days",
    datediff(
        "order_delivered_customer_date",
        "order_purchase_timestamp"
    )
).withColumn(
    "delivery_delay_days",
    datediff(
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    )
)

latest = latest.withColumn(
    "delivery_status",
    when(col("order_delivered_customer_date").isNull(),
         "Not Delivered")
    .when(col("delivery_delay_days").isNull(), "Unknown")
    .when(col("delivery_delay_days") > 0, "Late")
    .when(col("delivery_delay_days") < 0, "Early")
    .otherwise("On Time")
)

# COMMAND ----------

latest.createOrReplaceTempView("incremental_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.silver.orders AS target
# MAGIC USING incremental_orders AS source
# MAGIC ON target.order_id = source.order_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND source.last_updated > target.last_updated
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, order_status, last_updated
# MAGIC FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_ORDER_002';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, order_status, last_updated
# MAGIC FROM incremental_orders;

# COMMAND ----------

path = "/Volumes/ecommerce/landing/incremental_files/"

display(dbutils.fs.ls(path))

# COMMAND ----------

path = "/Volumes/ecommerce/landing/incremental_files/"

display(dbutils.fs.ls(path))

# COMMAND ----------

incremental = spark.read.parquet(
    path + "orders_20261225_001908_916470.parquet"
)

display(incremental.select(
    "order_id", "order_status", "last_updated"
))

# COMMAND ----------

from pyspark.sql.functions import col

schema = spark.table("ecommerce.bronze.orders").schema

for field in schema:
    if field.name in incremental.columns:
        incremental = incremental.withColumn(
            field.name,
            col(field.name).cast("string").cast(field.dataType)
        )

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

bronze_inc = incremental.withColumn(
    "ingestion_timestamp", current_timestamp()
).withColumn(
    "source_system", lit("MySQL")
)

# COMMAND ----------

from pyspark.sql.functions import to_date, year, month, datediff, when

latest = bronze_inc.withColumn(
    "order_date", to_date("order_purchase_timestamp")
).withColumn(
    "order_year", year("order_date")
).withColumn(
    "order_month", month("order_date")
).withColumn(
    "delivery_days",
    datediff("order_delivered_customer_date",
             "order_purchase_timestamp")
).withColumn(
    "delivery_delay_days",
    datediff("order_delivered_customer_date",
             "order_estimated_delivery_date")
)

latest = latest.withColumn(
    "delivery_status",
    when(col("order_delivered_customer_date").isNull(),
         "Not Delivered")
    .when(col("delivery_delay_days").isNull(), "Unknown")
    .when(col("delivery_delay_days") > 0, "Late")
    .when(col("delivery_delay_days") < 0, "Early")
    .otherwise("On Time")
)

# COMMAND ----------

latest.createOrReplaceTempView("incremental_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.silver.orders AS target
# MAGIC USING incremental_orders AS source
# MAGIC ON target.order_id = source.order_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND source.last_updated > target.last_updated
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, order_status, last_updated
# MAGIC FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_ORDER_002';

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.silver.orders AS target
# MAGIC USING incremental_orders AS source
# MAGIC ON target.order_id = source.order_id
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND source.last_updated > target.last_updated
# MAGIC THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, COUNT(*) AS total_records
# MAGIC FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_ORDER_002'
# MAGIC GROUP BY order_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY ecommerce.silver.orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, order_status, last_updated
# MAGIC FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_ORDER_002';

# COMMAND ----------

history = spark.sql(
    "DESCRIBE HISTORY ecommerce.silver.orders"
)

display(history.select(
    "version",
    "timestamp",
    "operation",
    "operationMetrics"
))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, order_status, last_updated
# MAGIC FROM ecommerce.silver.orders VERSION AS OF 1
# MAGIC WHERE order_id = 'TEST_ORDER_002';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE ecommerce.silver.orders
# MAGIC SET TBLPROPERTIES (
# MAGIC     delta.enableChangeDataFeed = true
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TBLPROPERTIES ecommerce.silver.orders;