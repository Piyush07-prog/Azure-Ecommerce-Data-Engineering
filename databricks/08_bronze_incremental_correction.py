# Databricks notebook source
from pyspark.sql.functions import col, lit, current_timestamp

path = "/Volumes/ecommerce/landing/incremental_files/"

# Saari incremental files retrieve kar rahe hain
files = sorted(
    f.path for f in dbutils.fs.ls(path)
    if f.name.endswith(".parquet")
)

print("Total Files:", len(files))

# Original Bronze Orders ka schema
schema = spark.table("ecommerce.bronze.orders").schema

combined = None

for file in files:

    df = spark.read.parquet(file)

    # Datatypes align kar rahe hain
    for field in schema:
        if field.name in df.columns:
            df = df.withColumn(
                field.name,
                col(field.name).cast("string").cast(field.dataType)
            )

    # Saari files combine kar rahe hain
    if combined is None:
        combined = df
    else:
        combined = combined.unionByName(df)

display(combined)


# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

# Exact duplicate records remove kar rahe hain
combined = combined.dropDuplicates()

# Technical metadata add kar rahe hain
combined = combined.withColumn(
    "ingestion_timestamp", current_timestamp()
).withColumn(
    "source_system", lit("MySQL")
)

display(combined.select(
    "order_id",
    "order_status",
    "order_approved_at",
    "last_updated"
).orderBy("last_updated"))

# COMMAND ----------

combined.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("ecommerce.bronze.orders_incremental")

print("Bronze Incremental Table Corrected!")

# COMMAND ----------

df = spark.table("ecommerce.bronze.orders_incremental")

df.printSchema()

print("Total Incremental Records:", df.count())

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number

bronze = spark.table(
    "ecommerce.bronze.orders_incremental"
)

window = Window.partitionBy("order_id").orderBy(
    col("last_updated").desc()
)

latest = bronze.withColumn(
    "rn", row_number().over(window)
).filter(
    col("rn") == 1
).drop("rn")

display(latest)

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

latest.createOrReplaceTempView("latest_bronze_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.silver.orders AS target
# MAGIC USING latest_bronze_orders AS source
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
# MAGIC     order_approved_at,
# MAGIC     delivery_days,
# MAGIC     delivery_status,
# MAGIC     last_updated
# MAGIC FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_ORDER_002';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, COUNT(*) AS total_records
# MAGIC FROM ecommerce.silver.orders
# MAGIC WHERE order_id = 'TEST_ORDER_002'
# MAGIC GROUP BY order_id;