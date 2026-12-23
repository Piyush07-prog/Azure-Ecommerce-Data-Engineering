# Required libraries import kar rahe hain
import pandas as pd
from pathlib import Path

# Datasets folder ka path define kar rahe hain
dataset_path = Path("datasets")

# Har dataset ki proposed primary key define kar rahe hain
# Composite key ke liye multiple columns use karenge
primary_keys = {
    "olist_customers_dataset.csv": ["customer_id"],
    "olist_orders_dataset.csv": ["order_id"],
    "olist_products_dataset.csv": ["product_id"],
    "olist_sellers_dataset.csv": ["seller_id"],
    "olist_order_items_dataset.csv": [
        "order_id", "order_item_id"
    ],
    "olist_order_payments_dataset.csv": [
        "order_id", "payment_sequential"
    ],
    "product_category_name_translation.csv": [
        "product_category_name"
    ]
}

print("PRIMARY KEY VALIDATION REPORT")
print("=" * 70)

# Har dataset aur uski primary key ko process karenge
for file_name, key_columns in primary_keys.items():

    # CSV file read kar rahe hain
    df = pd.read_csv(dataset_path / file_name, dtype=str)

    # Dataset ka naam aur primary key print kar rahe hain
    print(f"\nDataset: {file_name}")
    print(f"Primary Key: {key_columns}")

    # Dataset ki total rows count kar rahe hain
    total_rows = len(df)

    # Check kar rahe hain ki key columns mein NULL values hain ya nahi
    null_count = df[key_columns].isna().any(axis=1).sum()

    # Primary key ke basis par duplicate records check kar rahe hain
    duplicate_count = df.duplicated(subset=key_columns).sum()

    # Validation results print kar rahe hain
    print(f"Total Rows: {total_rows}")
    print(f"NULL Key Rows: {null_count}")
    print(f"Duplicate Keys: {duplicate_count}")

    # Agar NULL aur duplicate dono zero hain
    # Toh primary key validation pass hai
    if null_count == 0 and duplicate_count == 0:
        print("Validation Status: PASSED")
    else:
        print("Validation Status: FAILED")

    print("-" * 70)

print("\nPrimary Key Validation Completed!")