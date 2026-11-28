from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="gold_daily_sales",
    comment="Daily sales per outlet and product, enriched with region, channel and category",
)
@dp.expect("known_outlet", "region <> 'Unknown'")
@dp.expect("known_product", "category <> 'Unknown'")
def gold_daily_sales():
    orders = spark.read.table("silver_orders")
    outlets = spark.read.table("dim_outlets")
    products = spark.read.table("dim_products")

    return (
        orders.withColumn("sales_date", F.to_date("order_ts"))
        .join(outlets, "outlet_id", "left")
        .join(products, "sku", "left")
        .fillna(
            {
                "outlet_name": "Unknown",
                "region": "Unknown",
                "channel": "Unknown",
                "product_name": "Unknown",
                "category": "Unknown",
            }
        )
        .groupBy(
            "sales_date",
            "outlet_id",
            "outlet_name",
            "region",
            "channel",
            "sku",
            "product_name",
            "category",
        )
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("quantity").alias("units_sold"),
            F.sum(F.col("quantity") * F.col("unit_price")).alias("revenue_kes"),
        )
    )