
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, count, countDistinct, avg, round,
    date_format, datediff, when, coalesce, lit
)

PROJECT_DIR = Path(__file__).resolve().parents[1]
SILVER_DIR = PROJECT_DIR / "data" / "silver"
GOLD_DIR = PROJECT_DIR / "data" / "gold"

spark = (
    SparkSession.builder
    .appName("RetailPulse-Gold-Analytics")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def load_table(name):
    return spark.read.parquet(str(SILVER_DIR / name))


try:
    # Load Silver datasets
    orders = load_table("olist_orders_dataset")
    items = load_table("olist_order_items_dataset")
    payments = load_table("olist_order_payments_dataset")
    customers = load_table("olist_customers_dataset")
    products = load_table("olist_products_dataset")
    sellers = load_table("olist_sellers_dataset")
    categories = load_table("product_category_name_translation")

    # Aggregate items at order level to avoid join duplication
    order_items = (
        items.groupBy("order_id")
        .agg(
            sum("price").alias("item_revenue"),
            sum("freight_value").alias("freight_revenue"),
            count("*").alias("total_items")
        )
    )

    # Aggregate payments at order level
    order_payments = (
        payments.groupBy("order_id")
        .agg(
            sum("payment_value").alias("payment_total")
        )
    )

    # Common order-level dataset
    order_summary = (
        orders
        .join(order_items, "order_id", "left")
        .join(order_payments, "order_id", "left")
        .fillna({
            "item_revenue": 0,
            "freight_revenue": 0,
            "total_items": 0,
            "payment_total": 0
        })
    )

    # 1. SALES ANALYTICS
    sales_analytics = (
        order_summary
        .filter(col("order_purchase_timestamp").isNotNull())
        .withColumn(
            "order_month",
            date_format("order_purchase_timestamp", "yyyy-MM")
        )
        .groupBy("order_month")
        .agg(
            countDistinct("order_id").alias("total_orders"),
            round(sum("item_revenue"), 2).alias("total_item_revenue"),
            round(sum("freight_revenue"), 2).alias("total_freight"),
            round(sum("payment_total"), 2).alias("total_payments"),
            round(avg("item_revenue"), 2).alias("avg_item_revenue")
        )
        .orderBy("order_month")
    )

    sales_analytics.write.mode("overwrite").parquet(
        str(GOLD_DIR / "sales_analytics")
    )
    
    
    
    # 2. CUSTOMER ANALYTICS
    customer_analytics = (
        order_summary
        .join(customers, "customer_id", "left")
        .groupBy(
            "customer_unique_id",
            "customer_city",
            "customer_state"
        )
        .agg(
            countDistinct("order_id").alias("total_orders"),
            round(sum("item_revenue"), 2).alias("total_spending"),
            round(avg("item_revenue"), 2).alias("avg_order_value"),
            round(sum("payment_total"), 2).alias("total_payments")
        )
        .orderBy(col("total_spending").desc())
    )

    customer_analytics.write.mode("overwrite").parquet(
        str(GOLD_DIR / "customer_analytics")
    )

    # 3. PRODUCT ANALYTICS
    product_analytics = (
        items
        .join(products, "product_id", "left")
        .join(categories, "product_category_name", "left")
        .groupBy(
            "product_category_name",
            "product_category_name_english",
            "product_id"
        )
        .agg(
            countDistinct("order_id").alias("total_orders"),
            count("*").alias("units_sold"),
            round(sum("price"), 2).alias("total_revenue"),
            round(avg("price"), 2).alias("avg_selling_price")
        )
        .orderBy(col("total_revenue").desc())
    )

    product_analytics.write.mode("overwrite").parquet(
        str(GOLD_DIR / "product_analytics")
    )

    # 4. SELLER ANALYTICS
    seller_orders = (
        items
        .join(orders.select(
            "order_id",
            "order_status",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ), "order_id", "left")
        .groupBy("seller_id")
        .agg(
            countDistinct("order_id").alias("total_orders"),
            count("*").alias("units_sold"),
            round(sum("price"), 2).alias("total_revenue"),
            round(avg("price"), 2).alias("avg_item_price"),
            round(
                avg(
                    when(
                        col("order_delivered_customer_date").isNotNull(),
                        datediff(
                            "order_delivered_customer_date",
                            "order_estimated_delivery_date"
                        )
                    )
                ), 2
            ).alias("avg_delivery_variance_days"),
            sum(
                when(
                    col("order_status") == "delivered", 1
                ).otherwise(0)
            ).alias("delivered_order_items")
        )
        .join(sellers, "seller_id", "left")
        .orderBy(col("total_revenue").desc())
    )

    seller_orders.write.mode("overwrite").parquet(
        str(GOLD_DIR / "seller_analytics")
    )

    print("\n" + "=" * 55)
    print("RETAILPULSE GOLD ANALYTICS COMPLETED")
    print("=" * 55)

    for table in [
        "sales_analytics",
        "customer_analytics",
        "product_analytics",
        "seller_analytics"
    ]:
        df = spark.read.parquet(str(GOLD_DIR / table))
        print(f"\n{table}")
        print("Records:", df.count())
        df.show(5, truncate=False)

finally:
    spark.stop()
