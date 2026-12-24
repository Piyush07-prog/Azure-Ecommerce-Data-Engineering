import pandas as pd
import mysql.connector
import os
from dotenv import load_dotenv

load_dotenv()

connection = mysql.connector.connect(
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    database=os.getenv("DB_NAME")
)

# EXTRACT - MySQL se data nikal rahe hain
cursor = connection.cursor()
cursor.execute("SELECT * FROM customers")

df = pd.DataFrame(
    cursor.fetchall(),
    columns=cursor.column_names
)

print("Extracted Records:", len(df))

# TRANSFORM - Data clean kar rahe hain
df["customer_city"] = (
    df["customer_city"].str.strip().str.title()
)

df["customer_state"] = (
    df["customer_state"].str.strip().str.upper()
)

# Column names rename kar rahe hain
df = df.rename(columns={
    "customer_city": "city",
    "customer_state": "state",
    "customer_zip_code_prefix": "zip_code"
})

# LOAD - Cleaned data save kar rahe hain
df.to_parquet(
    "data_lake/etl_demo/customers_cleaned.parquet",
    index=False
)

print("Loaded Records:", len(df))
print(df.head().to_string(index=False))
print("ETL Pipeline Completed!")

cursor.close()
connection.close()