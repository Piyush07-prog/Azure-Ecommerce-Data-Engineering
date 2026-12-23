# Pandas library import kar rahe hain CSV files ko read aur analyze karne ke liye
import pandas as pd

# Path library import kar rahe hain files aur folders ke paths manage karne ke liye
from pathlib import Path


# Hamare datasets folder ka path define kar rahe hain
dataset_path = Path("datasets")


# Datasets folder ke andar saari CSV files find kar rahe hain
# sorted() files ko alphabetical order mein arrange karega
csv_files = sorted(dataset_path.glob("*.csv"))


# Output ki heading print kar rahe hain
print("OLIST DATASET OVERVIEW")

# 60 equal signs print kar rahe hain output ko readable banane ke liye
print("=" * 60)


# For loop ki help se har CSV file ko ek-ek karke process karenge
for file in csv_files:

    # CSV file ko read karke Pandas DataFrame mein store kar rahe hain
    # dtype=str se values text format mein read hongi
    # Isse ZIP codes ke starting zeros remove nahi honge
    df = pd.read_csv(file, dtype=str)

    # Current CSV file ka naam print kar rahe hain
    print(f"\nFile Name: {file.name}")

    # DataFrame mein total kitni rows hain, ye check kar rahe hain
    # shape[0] rows ki count return karta hai
    print(f"Total Rows: {df.shape[0]}")

    # DataFrame mein total kitne columns hain, ye check kar rahe hain
    # shape[1] columns ki count return karta hai
    print(f"Total Columns: {df.shape[1]}")

    # Saare column names ko list mein convert karke print kar rahe hain
    print(f"Column Names: {df.columns.tolist()}")

    # Har dataset ke output ko separate karne ke liye line print kar rahe hain
    print("-" * 60)


# Loop complete hone ke baad total CSV files ki count print kar rahe hain
print(f"\nTotal CSV Files: {len(csv_files)}")