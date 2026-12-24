import os
import pandas as pd
import mysql.connector
from dotenv import load_dotenv

load_dotenv()

# Loaded Parquet file read kar rahe hain
df = pd.read_parquet(
    "data_lake/landing/orders.parquet"
)

# Loaded data ka latest timestamp nikal rahe hain
watermark = df["last_updated"].max()

# MySQL se connection bana rahe hain
connection = mysql.connector.connect(
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    database=os.getenv("DB_NAME")
)

cursor = connection.cursor()

# Successful Full Load ka watermark save kar rahe hain
cursor.execute(
    """
    UPDATE watermark_control
    SET last_watermark = %s
    WHERE table_name = 'orders'
    """,
    (watermark.to_pydatetime(),)
)

connection.commit()

print("Watermark initialized:", watermark)

cursor.close()
connection.close()