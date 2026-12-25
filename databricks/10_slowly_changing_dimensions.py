# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ecommerce.gold.dim_customers_scd1
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM ecommerce.gold.dim_customers;

# COMMAND ----------

from pyspark.sql import functions as F

# Actual customer dimension se ek customer select kar rahe hain
customer = spark.table(
    "ecommerce.gold.dim_customers"
).filter(
    F.col("customer_state") == "SP"
).orderBy("customer_id").limit(1)

# Original customer information
display(customer)

# COMMAND ----------

# Customer relocation simulate kar rahe hain
incoming_customer = customer.withColumn(
    "customer_city", F.lit("Rio de Janeiro")
).withColumn(
    "customer_state", F.lit("RJ")
)

incoming_customer.createOrReplaceTempView(
    "incoming_customer"
)

display(incoming_customer)

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.gold.dim_customers_scd1 AS target
# MAGIC
# MAGIC USING incoming_customer AS source
# MAGIC
# MAGIC ON target.customer_id = source.customer_id
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC     UPDATE SET
# MAGIC         target.customer_city = source.customer_city,
# MAGIC         target.customer_state = source.customer_state
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_key,
# MAGIC     customer_city,
# MAGIC     customer_state
# MAGIC FROM ecommerce.gold.dim_customers_scd1
# MAGIC WHERE customer_id IN (
# MAGIC     SELECT customer_id
# MAGIC     FROM incoming_customer
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS ecommerce.gold.dim_customers_scd2
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT
# MAGIC     *,
# MAGIC     current_timestamp() AS effective_start_date,
# MAGIC     CAST(NULL AS TIMESTAMP) AS effective_end_date,
# MAGIC     TRUE AS is_current
# MAGIC FROM ecommerce.gold.dim_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     SUM(
# MAGIC         CASE WHEN is_current = true
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS active_records
# MAGIC FROM ecommerce.gold.dim_customers_scd2;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_city,
# MAGIC     effective_start_date,
# MAGIC     effective_end_date,
# MAGIC     is_current
# MAGIC FROM ecommerce.gold.dim_customers_scd2
# MAGIC LIMIT 5;

# COMMAND ----------

from pyspark.sql import functions as F

# Current customer records read kar rahe hain
current = spark.table(
    "ecommerce.gold.dim_customers_scd2"
).filter(F.col("is_current") == True)

# Ek existing customer select kar rahe hain
customer = current.filter(
    F.col("customer_state") == "SP"
).orderBy("customer_id").limit(1)

# Customer relocation simulate kar rahe hain
incoming = customer.withColumn(
    "customer_city", F.lit("Rio de Janeiro")
).withColumn(
    "customer_state", F.lit("RJ")
)

display(incoming)

# COMMAND ----------

# Existing attributes ka hash
current_hash = current.withColumn(
    "attribute_hash",
    F.sha2(
        F.to_json(F.struct(
            "customer_city",
            "customer_state"
        )),
        256
    )
)

# Incoming attributes ka hash
incoming_hash = incoming.withColumn(
    "attribute_hash",
    F.sha2(
        F.to_json(F.struct(
            "customer_city",
            "customer_state"
        )),
        256
    )
)

# COMMAND ----------

changed = incoming_hash.alias("s").join(
    current_hash.alias("t"),
    F.col("s.customer_id") == F.col("t.customer_id"),
    "inner"
).filter(
    F.col("s.attribute_hash") !=
    F.col("t.attribute_hash")
).select("s.*").drop("attribute_hash")

display(changed)

# COMMAND ----------

# Ek fixed change timestamp capture kar rahe hain
change_time = spark.sql(
    "SELECT current_timestamp() AS ts"
).first()["ts"]

changed = changed.withColumn(
    "effective_start_date",
    F.lit(change_time).cast("timestamp")
).withColumn(
    "effective_end_date",
    F.lit(None).cast("timestamp")
).withColumn(
    "is_current",
    F.lit(True)
)

# Historical version ke liye unique key
changed = changed.withColumn(
    "customer_key",
    F.sha2(
        F.concat_ws(
            "|",
            F.col("customer_id"),
            F.col("effective_start_date").cast("string")
        ),
        256
    )
)

# COMMAND ----------

# Existing record expire karne ke liye
expire_rows = changed.withColumn(
    "merge_key", F.col("customer_id")
)

# New record insert karne ke liye
insert_rows = changed.withColumn(
    "merge_key", F.lit(None).cast("string")
)

# Combine both operations
staged = expire_rows.unionByName(insert_rows)

staged.createOrReplaceTempView("scd2_staging")

display(staged.select(
    "customer_id",
    "customer_city",
    "merge_key"
))

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO ecommerce.gold.dim_customers_scd2 AS target
# MAGIC USING scd2_staging AS source
# MAGIC
# MAGIC ON target.customer_id = source.merge_key
# MAGIC AND target.is_current = TRUE
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC     UPDATE SET
# MAGIC         target.is_current = FALSE,
# MAGIC         target.effective_end_date =
# MAGIC             source.effective_start_date
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT (
# MAGIC         customer_key,
# MAGIC         customer_id,
# MAGIC         customer_unique_id,
# MAGIC         customer_zip_code_prefix,
# MAGIC         customer_city,
# MAGIC         customer_state,
# MAGIC         effective_start_date,
# MAGIC         effective_end_date,
# MAGIC         is_current
# MAGIC     )
# MAGIC     VALUES (
# MAGIC         source.customer_key,
# MAGIC         source.customer_id,
# MAGIC         source.customer_unique_id,
# MAGIC         source.customer_zip_code_prefix,
# MAGIC         source.customer_city,
# MAGIC         source.customer_state,
# MAGIC         source.effective_start_date,
# MAGIC         source.effective_end_date,
# MAGIC         source.is_current
# MAGIC     );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_key,
# MAGIC     customer_city,
# MAGIC     customer_state,
# MAGIC     effective_start_date,
# MAGIC     effective_end_date,
# MAGIC     is_current
# MAGIC FROM ecommerce.gold.dim_customers_scd2
# MAGIC WHERE customer_id IN (
# MAGIC     SELECT customer_id
# MAGIC     FROM scd2_staging
# MAGIC )
# MAGIC ORDER BY effective_start_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT customer_key) AS unique_keys,
# MAGIC     COUNT(DISTINCT customer_id) AS unique_customers,
# MAGIC     COUNT_IF(is_current) AS active_records,
# MAGIC     COUNT_IF(NOT is_current) AS historical_records
# MAGIC FROM ecommerce.gold.dim_customers_scd2;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_id, COUNT(*) AS active_count
# MAGIC FROM ecommerce.gold.dim_customers_scd2
# MAGIC WHERE is_current = TRUE
# MAGIC GROUP BY customer_id
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC