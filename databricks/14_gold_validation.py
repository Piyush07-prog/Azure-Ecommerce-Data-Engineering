# Databricks notebook source
expected_counts = {
    "dim_customers": 99441,
    "dim_products": 32951,
    "dim_sellers": 3095,
    "fact_sales": 112650,
    "fact_orders": 99441,
    "fact_payments": 103886
}

for table, expected in expected_counts.items():

    actual = spark.table(
        f"ecommerce.gold.{table}"
    ).count()

    status = "PASSED" if actual == expected else "FAILED"

    print(table, expected, actual, status)

# COMMAND ----------

fact_keys = {
    "fact_sales": ["order_id", "order_item_id"],
    "fact_orders": ["order_id"],
    "fact_payments": ["order_id", "payment_sequential"]
}

for table, keys in fact_keys.items():

    df = spark.table(f"ecommerce.gold.{table}")

    duplicates = df.count() - df.select(
        *keys
    ).distinct().count()

    print(table, "Duplicates:", duplicates)

    assert duplicates == 0

# COMMAND ----------

relationships = {
    "fact_sales": {
        "dim_customers": "customer_key",
        "dim_products": "product_key",
        "dim_sellers": "seller_key",
        "dim_date": "date_key"
    },
    "fact_orders": {
        "dim_customers": "customer_key",
        "dim_date": "date_key"
    },
    "fact_payments": {
        "dim_customers": "customer_key",
        "dim_date": "date_key"
    }
}

for fact, dimensions in relationships.items():

    fact_df = spark.table(f"ecommerce.gold.{fact}")

    for dim, key in dimensions.items():

        dim_df = spark.table(f"ecommerce.gold.{dim}")

        missing = fact_df.join(
            dim_df.select(key),
            key,
            "left_anti"
        ).count()

        print(fact, dim, "Orphans:", missing)

        assert missing == 0

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     (
# MAGIC         SELECT ROUND(SUM(price), 2)
# MAGIC         FROM ecommerce.gold.fact_sales
# MAGIC         WHERE order_status = 'delivered'
# MAGIC     ) AS sales_gmv,
# MAGIC
# MAGIC     (
# MAGIC         SELECT ROUND(SUM(product_sales), 2)
# MAGIC         FROM ecommerce.gold.fact_orders
# MAGIC         WHERE order_status = 'delivered'
# MAGIC     ) AS orders_gmv,
# MAGIC
# MAGIC     (
# MAGIC         SELECT ROUND(SUM(gmv), 2)
# MAGIC         FROM ecommerce.gold.agg_monthly_sales
# MAGIC     ) AS aggregated_gmv;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     COUNT_IF(is_current) AS active_records
# MAGIC FROM ecommerce.gold.dim_customers_scd2
# MAGIC GROUP BY customer_id
# MAGIC HAVING COUNT_IF(is_current) != 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'fact_sales' AS table_name, COUNT(*) AS test_records
# MAGIC FROM ecommerce.gold.fact_sales
# MAGIC WHERE order_id LIKE 'TEST%'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'fact_orders', COUNT(*)
# MAGIC FROM ecommerce.gold.fact_orders
# MAGIC WHERE order_id LIKE 'TEST%'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'fact_payments', COUNT(*)
# MAGIC FROM ecommerce.gold.fact_payments
# MAGIC WHERE order_id LIKE 'TEST%';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN ecommerce.gold;