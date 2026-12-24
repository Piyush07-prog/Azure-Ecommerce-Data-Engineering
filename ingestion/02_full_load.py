import pandas as pd
import mysql.connector
import os
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

# Database configuration load kar rahe hain
load_dotenv()

connection = mysql.connector.connect(
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    database=os.getenv("DB_NAME")
)

cursor = connection.cursor()

# Source tables ki list bana rahe hain
tables = [
    "customers",
    "sellers",
    "category_translation",
    "products",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "geolocation"
]

# Har table ko ek-ek karke extract karenge
for table in tables:

    cursor.execute(f"SELECT * FROM {table}")

    columns = cursor.column_names
    total_rows = 0
    batches = []

    # Ek baar mein 50,000 records retrieve karenge
    while True:

        records = cursor.fetchmany(50000)

        if not records:
            break

        df = pd.DataFrame(records, columns=columns)
        batches.append(pa.Table.from_pandas(df, preserve_index=False))

        total_rows += len(df)

    # Batches combine karke Parquet file save karenge
    data = pa.concat_tables(batches, promote_options="permissive")

    pq.write_table(
        data,
        f"data_lake/landing/{table}.parquet"
    )

    print(f"{table}: {total_rows} records loaded")

cursor.close()
connection.close()

print("Full Load Completed Successfully!")