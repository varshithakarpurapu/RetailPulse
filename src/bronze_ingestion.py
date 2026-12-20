
from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_DIR / "data" / "raw"
BRONZE_DIR = PROJECT_DIR / "data" / "bronze"

spark = (
    SparkSession.builder
    .appName("RetailPulse-Bronze-Ingestion")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    csv_files = sorted(RAW_DIR.glob("*.csv"))

    if not csv_files:
        raise FileNotFoundError("No CSV files found in data/raw")

    for csv_file in csv_files:
        table_name = csv_file.stem

        print(f"\nProcessing: {table_name}")

        df = (
            spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(str(csv_file))
        )

        output_path = BRONZE_DIR / table_name

        df.write.mode("overwrite").parquet(str(output_path))

        print(f"Columns: {len(df.columns)}")
        print(f"Saved to: {output_path}")

    print("\nBronze ingestion completed successfully!")

finally:
    spark.stop()
