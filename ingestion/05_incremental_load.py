import os
import pyarrow as pa  
import pandas as pd
import mysql.connector
import pyarrow.parquet as pq
from dotenv import load_dotenv

load_dotenv()

# MySQL se connection bana rahe hain
connection = mysql.connector.connect(
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    database=os.getenv("DB_NAME")
)

cursor = connection.cursor()

# Purana watermark retrieve kar rahe hain
cursor.execute("""
    SELECT last_watermark
    FROM watermark_control
    WHERE table_name = 'orders'
""")

old_watermark = cursor.fetchone()[0]

# Latest timestamp retrieve kar rahe hain
cursor.execute("SELECT MAX(last_updated) FROM orders")

new_watermark = cursor.fetchone()[0]

# Sirf new aur updated records extract kar rahe hain
cursor.execute("""
    SELECT * FROM orders
    WHERE last_updated > %s
    AND last_updated <= %s
""", (old_watermark, new_watermark))

records = cursor.fetchall()
columns = cursor.column_names

df = pd.DataFrame(records, columns=columns)
df = pd.DataFrame(records, columns=columns)

# Full Load ka original schema retrieve kar rahe hain
orders_schema = pq.read_schema(
    "data_lake/landing/orders.parquet"
)

# Timestamp columns ka datatype correct kar rahe hain
for field in orders_schema:
    if pa.types.is_timestamp(field.type):
        df[field.name] = pd.to_datetime(df[field.name])

if not df.empty:

    # Har incremental batch ki separate file banayenge
    timestamp = new_watermark.strftime("%Y%m%d_%H%M%S_%f")

    file = (
        f"data_lake/landing/incremental/"
        f"orders_{timestamp}.parquet"
    )

      # Explicit schema ke saath Arrow table create kar rahe hain
    arrow_table = pa.Table.from_pandas(
        df,
        schema=orders_schema,
        preserve_index=False,
        safe=True
    )

    # Correct schema ke saath Parquet file save kar rahe hain
    pq.write_table(arrow_table, file)

    # Saved records validate kar rahe hain
    saved_rows = pq.ParquetFile(file).metadata.num_rows

    if saved_rows != len(df):
        raise ValueError("Row count mismatch")

    # Successful load ke baad watermark update karenge
    cursor.execute("""
        UPDATE watermark_control
        SET last_watermark = %s
        WHERE table_name = 'orders'
    """, (new_watermark,))

    connection.commit()

    print("Incremental Records Loaded:", len(df))

else:
    print("No new or updated records found")

cursor.close()
connection.close()