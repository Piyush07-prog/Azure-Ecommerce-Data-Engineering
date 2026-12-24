# Databricks notebook source
# Spark version check kar rahe hain
print(spark.version)

# COMMAND ----------

# Sample orders data bana rahe hain
data = [
    ("O001", "Mobile", 15000),
    ("O002", "Laptop", 45000),
    ("O003", "Mouse", 500),
    ("O004", "Keyboard", 1500)
]

# Column names define kar rahe hain
columns = ["order_id", "product", "price"]

# PySpark DataFrame create kar rahe hain
df = spark.createDataFrame(data, columns)

# Data display kar rahe hain
display(df)

# COMMAND ----------

# Column names aur data types check kar rahe hain
df.printSchema()

# COMMAND ----------

# Total records count kar rahe hain
df.count()

# COMMAND ----------

# Sirf product aur price columns select kar rahe hain
df.select("product", "price").show()

# COMMAND ----------

# 1000 se zyada price wale products select kar rahe hain
df.filter(df.price > 1000).show()

# COMMAND ----------

# 10% discount ke baad final price calculate kar rahe hain
df.withColumn("final_price", df.price * 0.90).show()

# COMMAND ----------

# Price column ka naam change kar rahe hain
df.withColumnRenamed("price", "product_price").show()

# COMMAND ----------

# Highest price se lowest price tak sort kar rahe hain
df.orderBy(df.price.desc()).show()

# COMMAND ----------

# Total records count kar rahe hain
print(df.count())

# Data display kar rahe hain
df.show()

# First two records retrieve kar rahe hain
print(df.take(2))

# COMMAND ----------

# Transformation 1
filtered_df = df.filter(df.price > 1000)

# Transformation 2
result_df = filtered_df.select("product", "price")

# COMMAND ----------

# Action - actual computation trigger kar rahe hain
result_df.show()

# COMMAND ----------

# Spark ka execution plan check kar rahe hain
result_df.explain(True)