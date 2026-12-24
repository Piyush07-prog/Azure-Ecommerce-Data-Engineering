import mysql.connector
import os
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

tables = [
    "customers", "sellers", "category_translation",
    "products", "orders", "order_items",
    "order_payments", "order_reviews", "geolocation"
]

for table in tables:

    # MySQL table ki row count nikal rahe hain
    cursor.execute(f"SELECT COUNT(*) FROM {table}")
    source_count = cursor.fetchone()[0]

    # Parquet file ki row count nikal rahe hain
    file = f"data_lake/landing/{table}.parquet"
    target_count = pq.ParquetFile(file).metadata.num_rows

    # Source aur target count compare kar rahe hain
    if source_count == target_count:
        status = "PASSED"
    else:
        status = "FAILED"

    print(table, source_count, target_count, status)

cursor.close()
connection.close()