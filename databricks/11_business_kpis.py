# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders,
# MAGIC
# MAGIC     COUNT_IF(order_status = 'delivered')
# MAGIC         AS delivered_orders,
# MAGIC
# MAGIC     COUNT_IF(order_status = 'canceled')
# MAGIC         AS canceled_orders,
# MAGIC
# MAGIC     ROUND(SUM(
# MAGIC         CASE WHEN order_status = 'delivered'
# MAGIC         THEN product_sales ELSE 0 END
# MAGIC     ), 2) AS delivered_product_sales,
# MAGIC
# MAGIC     ROUND(SUM(
# MAGIC         CASE WHEN order_status = 'delivered'
# MAGIC         THEN total_freight ELSE 0 END
# MAGIC     ), 2) AS delivered_freight
# MAGIC
# MAGIC FROM ecommerce.gold.fact_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     ROUND(SUM(product_sales), 2) AS delivered_gmv,
# MAGIC
# MAGIC     ROUND(SUM(order_amount), 2)
# MAGIC         AS freight_inclusive_order_value,
# MAGIC
# MAGIC     ROUND(AVG(order_amount), 2) AS average_order_value
# MAGIC
# MAGIC FROM ecommerce.gold.fact_orders
# MAGIC WHERE order_status = 'delivered';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     d.year,
# MAGIC     d.month,
# MAGIC     d.month_name,
# MAGIC
# MAGIC     COUNT(*) AS total_orders,
# MAGIC
# MAGIC     ROUND(SUM(f.product_sales), 2)
# MAGIC         AS monthly_sales
# MAGIC
# MAGIC FROM ecommerce.gold.fact_orders f
# MAGIC
# MAGIC JOIN ecommerce.gold.dim_date d
# MAGIC     ON f.date_key = d.date_key
# MAGIC
# MAGIC WHERE f.order_status = 'delivered'
# MAGIC
# MAGIC GROUP BY d.year, d.month, d.month_name
# MAGIC ORDER BY d.year, d.month;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH monthly_sales AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         d.year,
# MAGIC         d.month,
# MAGIC         SUM(f.product_sales) AS sales
# MAGIC
# MAGIC     FROM ecommerce.gold.fact_orders f
# MAGIC
# MAGIC     JOIN ecommerce.gold.dim_date d
# MAGIC         ON f.date_key = d.date_key
# MAGIC
# MAGIC     WHERE f.order_status = 'delivered'
# MAGIC
# MAGIC     GROUP BY d.year, d.month
# MAGIC ),
# MAGIC
# MAGIC previous_sales AS (
# MAGIC
# MAGIC     SELECT *,
# MAGIC         LAG(sales) OVER (
# MAGIC             ORDER BY year, month
# MAGIC         ) AS previous_month_sales
# MAGIC
# MAGIC     FROM monthly_sales
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     year,
# MAGIC     month,
# MAGIC     ROUND(sales, 2) AS sales,
# MAGIC     ROUND(previous_month_sales, 2)
# MAGIC         AS previous_month_sales,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             sales - previous_month_sales,
# MAGIC             previous_month_sales
# MAGIC         ) * 100,
# MAGIC         2
# MAGIC     ) AS growth_percentage
# MAGIC
# MAGIC FROM previous_sales
# MAGIC ORDER BY year, month;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH customer_orders AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         c.customer_unique_id,
# MAGIC         COUNT(DISTINCT f.order_id) AS total_orders
# MAGIC
# MAGIC     FROM ecommerce.gold.fact_orders f
# MAGIC
# MAGIC     JOIN ecommerce.gold.dim_customers c
# MAGIC         ON f.customer_key = c.customer_key
# MAGIC
# MAGIC     WHERE f.order_status = 'delivered'
# MAGIC       AND c.customer_unique_id IS NOT NULL
# MAGIC
# MAGIC     GROUP BY c.customer_unique_id
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_customers,
# MAGIC
# MAGIC     COUNT_IF(total_orders > 1)
# MAGIC         AS repeat_customers,
# MAGIC
# MAGIC     COUNT_IF(total_orders = 1)
# MAGIC         AS one_time_customers,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             COUNT_IF(total_orders > 1),
# MAGIC             COUNT(*)
# MAGIC         ) * 100,
# MAGIC         2
# MAGIC     ) AS repeat_customer_rate
# MAGIC
# MAGIC FROM customer_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS evaluated_deliveries,
# MAGIC
# MAGIC     ROUND(AVG(delivery_days), 2)
# MAGIC         AS average_delivery_days,
# MAGIC
# MAGIC     COUNT_IF(delivery_status = 'Late')
# MAGIC         AS late_deliveries,
# MAGIC
# MAGIC     COUNT_IF(delivery_status = 'Early')
# MAGIC         AS early_deliveries,
# MAGIC
# MAGIC     COUNT_IF(delivery_status = 'On Time')
# MAGIC         AS on_time_deliveries,
# MAGIC
# MAGIC     ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC             COUNT_IF(delivery_status = 'Late'),
# MAGIC             COUNT(*)
# MAGIC         ) * 100,
# MAGIC         2
# MAGIC     ) AS late_delivery_rate
# MAGIC
# MAGIC FROM ecommerce.gold.fact_orders
# MAGIC
# MAGIC WHERE order_status = 'delivered'
# MAGIC AND delivery_status IN ('Late', 'Early', 'On Time')
# MAGIC AND delivery_days >= 0;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH seller_sales AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         s.seller_id,
# MAGIC         s.seller_city,
# MAGIC         SUM(f.price) AS total_sales
# MAGIC
# MAGIC     FROM ecommerce.gold.fact_sales f
# MAGIC
# MAGIC     JOIN ecommerce.gold.dim_sellers s
# MAGIC         ON f.seller_key = s.seller_key
# MAGIC
# MAGIC     WHERE f.order_status = 'delivered'
# MAGIC
# MAGIC     GROUP BY s.seller_id, s.seller_city
# MAGIC ),
# MAGIC
# MAGIC ranked_sellers AS (
# MAGIC
# MAGIC     SELECT *,
# MAGIC         DENSE_RANK() OVER (
# MAGIC             ORDER BY total_sales DESC
# MAGIC         ) AS seller_rank
# MAGIC
# MAGIC     FROM seller_sales
# MAGIC )
# MAGIC
# MAGIC SELECT *
# MAGIC FROM ranked_sellers
# MAGIC WHERE seller_rank <= 10
# MAGIC ORDER BY seller_rank, seller_id;