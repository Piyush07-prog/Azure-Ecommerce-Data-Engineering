# Required libraries import kar rahe hain
import pandas as pd
from pathlib import Path

# Datasets folder ka path define kar rahe hain
dataset_path = Path("datasets")

# Saari CSV files find kar rahe hain
csv_files = sorted(dataset_path.glob("*.csv"))

# Output ki heading print kar rahe hain
print("OLIST DATA PROFILING REPORT")
print("=" * 70)

# Har CSV file ko ek-ek karke process karenge
for file in csv_files:

    # CSV read kar rahe hain
    # ZIP code prefixes ko string rakh rahe hain
    # Taaki starting zeros remove na ho
    header = pd.read_csv(file, nrows=0)

    zip_columns = {
        col: str
        for col in header.columns
        if "zip_code_prefix" in col
    }

    df = pd.read_csv(file, dtype=zip_columns)

    # Dataset ka naam print kar rahe hain
    print(f"\nDataset: {file.name}")

    # Total rows aur columns check kar rahe hain
    print(f"Total Rows: {df.shape[0]}")
    print(f"Total Columns: {df.shape[1]}")

    # Dataset ke first 5 records dekh rahe hain
    print("\nSample Records:")
    print(df.head())

    # Har column ka inferred data type check kar rahe hain
    print("\nData Types:")
    print(df.dtypes)

    # Har column mein missing values count kar rahe hain
    print("\nMissing Values:")
    print(df.isna().sum())

    # Missing values ka percentage calculate kar rahe hain
    print("\nMissing Values Percentage:")
    print((df.isna().mean() * 100).round(2))

    # Completely identical rows count kar rahe hain
    print("\nDuplicate Records:")
    print(df.duplicated().sum())

    # Har column mein distinct non-null values count kar rahe hain
    print("\nUnique Values:")
    print(df.nunique())

    # Har dataset ka output separate kar rahe hain
    print("=" * 70)

print("\nData Profiling Completed Successfully!")