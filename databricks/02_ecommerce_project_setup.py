# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ecommerce;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce.landing;
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS ecommerce.landing.raw_files;

# COMMAND ----------

# Volume mein uploaded files check kar rahe hain
path = "/Volumes/ecommerce/landing/raw_files/"

display(dbutils.fs.ls(path))

# COMMAND ----------

# Customers ka actual data read kar rahe hain
df = spark.read.parquet(path + "customers.parquet")

display(df.limit(5))

# COMMAND ----------

# Customers ka actual data read kar rahe hain
df = spark.read.parquet(path + "customers.parquet")

display(df.limit(5))

# COMMAND ----------

# Total customers count verify kar rahe hain
print(df.count())