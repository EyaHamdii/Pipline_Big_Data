from pymongo import MongoClient
import pandas as pd

print("Connecting to MongoDB...")
client = MongoClient("mongodb://localhost:27017")

col = client["otn_kpi"]["kpi_clean"]

print("Exporting 776,703 documents... (~3 minutes)")
df = pd.DataFrame(list(col.find({}, {"_id": 0})))

print(f"Saving CSV... {len(df):,} rows")

df.to_csv(
    r"C:\Users\eyaha\OneDrive\Desktop\kpi_clean.csv",
    index=False
)

print("✅ Done!")
client.close()