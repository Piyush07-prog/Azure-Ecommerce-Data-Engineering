import mysql.connector
import os
from dotenv import load_dotenv

# Database ki configuration load kar rahe hain
load_dotenv()

# MySQL se connection bana rahe hain
connection = mysql.connector.connect(
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    database=os.getenv("DB_NAME")
)

print("MySQL Connection Successful!")

# SQL query execute kar rahe hain
cursor = connection.cursor()
cursor.execute("SELECT COUNT(*) FROM orders")

# Query ka result retrieve kar rahe hain
result = cursor.fetchone()

print("Total Orders:", result[0])

# Database connection close kar rahe hain
cursor.close()
connection.close()