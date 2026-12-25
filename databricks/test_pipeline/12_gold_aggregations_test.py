# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_test.gold.agg_monthly_sales
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC     d.month_name,
# MAGIC
# MAGIC     COUNT(*) AS total_orders,
# MAGIC
# MAGIC     ROUND(SUM(f.product_sales), 2) AS gmv,
# MAGIC
# MAGIC     ROUND(SUM(f.total_freight), 2) AS total_freight,
# MAGIC
# MAGIC     ROUND(SUM(f.order_amount), 2) AS total_order_amount,
# MAGIC
# MAGIC     ROUND(AVG(f.order_amount), 2) AS average_order_value
# MAGIC
# MAGIC FROM ecommerce_test.gold.fact_orders f
# MAGIC
# MAGIC JOIN ecommerce_test.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC WHERE f.order_status = 'delivered'
# MAGIC
# MAGIC GROUP BY d.year, d.month, d.month_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_test.gold.agg_monthly_sales
# MAGIC ORDER BY year, month;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_test.gold.agg_category_sales
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     p.product_category_name_english AS category,
# MAGIC
# MAGIC     COUNT(*) AS total_items_sold,
# MAGIC
# MAGIC     COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC
# MAGIC     ROUND(SUM(f.price), 2) AS total_sales,
# MAGIC
# MAGIC     ROUND(SUM(f.freight_value), 2) AS total_freight,
# MAGIC
# MAGIC     ROUND(AVG(f.price), 2) AS average_item_price
# MAGIC
# MAGIC FROM ecommerce_test.gold.fact_sales f
# MAGIC
# MAGIC JOIN ecommerce_test.gold.dim_products p
# MAGIC     ON f.product_key = p.product_key
# MAGIC
# MAGIC WHERE f.order_status = 'delivered'
# MAGIC
# MAGIC GROUP BY p.product_category_name_english;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_test.gold.agg_category_sales
# MAGIC ORDER BY total_sales DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_test.gold.agg_seller_performance
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     s.seller_id,
# MAGIC     s.seller_city,
# MAGIC     s.seller_state,
# MAGIC
# MAGIC     COUNT(*) AS total_items_sold,
# MAGIC
# MAGIC     COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC
# MAGIC     ROUND(SUM(f.price), 2) AS total_sales,
# MAGIC
# MAGIC     ROUND(SUM(f.freight_value), 2) AS total_freight
# MAGIC
# MAGIC FROM ecommerce_test.gold.fact_sales f
# MAGIC
# MAGIC JOIN ecommerce_test.gold.dim_sellers s
# MAGIC     ON f.seller_key = s.seller_key
# MAGIC
# MAGIC WHERE f.order_status = 'delivered'
# MAGIC
# MAGIC GROUP BY
# MAGIC     s.seller_id,
# MAGIC     s.seller_city,
# MAGIC     s.seller_state;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_test.gold.agg_seller_performance
# MAGIC ORDER BY total_sales DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ecommerce_test.gold.agg_delivery_performance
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
# MAGIC FROM ecommerce_test.gold.fact_orders f
# MAGIC
# MAGIC JOIN ecommerce_test.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC WHERE f.order_status = 'delivered'
# MAGIC AND f.delivery_status IN ('Late', 'Early', 'On Time')
# MAGIC AND f.delivery_days >= 0
# MAGIC
# MAGIC GROUP BY d.year, d.month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM ecommerce_test.gold.agg_delivery_performance
# MAGIC ORDER BY year, month;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     (
# MAGIC         SELECT ROUND(SUM(product_sales), 2)
# MAGIC         FROM ecommerce_test.gold.fact_orders
# MAGIC         WHERE order_status = 'delivered'
# MAGIC     ) AS fact_gmv,
# MAGIC
# MAGIC     (
# MAGIC         SELECT ROUND(SUM(gmv), 2)
# MAGIC         FROM ecommerce_test.gold.agg_monthly_sales
# MAGIC     ) AS aggregated_gmv;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN ecommerce_test.gold;