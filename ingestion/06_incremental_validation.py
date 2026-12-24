import pandas as pd
from pathlib import Path

# Incremental folder ka path
path = Path("data_lake/landing/incremental")

# Saari Parquet files read kar rahe hain
for file in sorted(path.glob("*.parquet")):

    df = pd.read_parquet(file)

    print("\nFile:", file.name)
    print("Total Records:", len(df))

    # Important columns display kar rahe hain
    print(df[[
        "order_id",
        "order_status",
        "last_updated"
    ]].to_string(index=False))
    