
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, count, when

PROJECT_DIR = Path(__file__).resolve().parents[1]
BRONZE_DIR = PROJECT_DIR / "data" / "bronze"
SILVER_DIR = PROJECT_DIR / "data" / "silver"

spark = (
    SparkSession.builder
    .appName("RetailPulse-Silver-Transformation")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

timestamp_columns = {
    "olist_orders_dataset": [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ],
    "olist_order_items_dataset": ["shipping_limit_date"],
    "olist_order_reviews_dataset": [
        "review_creation_date",
        "review_answer_timestamp"
    ]
}

try:
    for dataset_path in sorted(BRONZE_DIR.iterdir()):
        if not dataset_path.is_dir():
            continue

        table_name = dataset_path.name
        print(f"\nProcessing: {table_name}")

        df = spark.read.parquet(str(dataset_path))

        initial_count = df.count()

        df = df.dropDuplicates()
        
        # Convert timestamp columns
        for column_name in timestamp_columns.get(table_name, []):
            df = df.withColumn(
                column_name,
                to_timestamp(col(column_name))
            )

        # Remove records without essential identifiers
        if table_name == "olist_orders_dataset":
            df = df.filter(col("order_id").isNotNull())
        elif table_name == "olist_customers_dataset":
            df = df.filter(col("customer_id").isNotNull())
        elif table_name == "olist_products_dataset":
            df = df.filter(col("product_id").isNotNull())
        elif table_name == "olist_sellers_dataset":
            df = df.filter(col("seller_id").isNotNull())
        elif table_name == "olist_order_items_dataset":
            df = df.filter(
                col("order_id").isNotNull() &
                col("product_id").isNotNull() &
                col("seller_id").isNotNull()
            )

        final_count = df.count()
        removed_count = initial_count - final_count

        output_path = SILVER_DIR / table_name

        df.write.mode("overwrite").parquet(str(output_path))

        print(f"Initial records: {initial_count}")
        print(f"Final records: {final_count}")
        print(f"Records removed: {removed_count}")
        print(f"Saved to: {output_path}")

    print("\nSilver transformation completed successfully!")

finally:
    spark.stop()
