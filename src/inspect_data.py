
import os
import pandas as pd

DATA_PATH = "data/raw"

for filename in os.listdir(DATA_PATH):
    if filename.endswith(".csv"):
        file_path = os.path.join(DATA_PATH, filename)

        df = pd.read_csv(file_path, nrows=5)

        print("\n" + "=" * 70)
        print("FILE:", filename)
        print("COLUMNS:", list(df.columns))
        print("SAMPLE DATA:")
        print(df.head(3).to_string(index=False))
