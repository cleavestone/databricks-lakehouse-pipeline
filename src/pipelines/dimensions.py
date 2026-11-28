from pyspark import pipelines as dp

LANDING_PATH = spark.conf.get("landing_path")


@dp.materialized_view(
    name="dim_products",
    comment="Product catalog from the reference files",
)
def dim_products():
    return (
        spark.read.option("header", "true")
        .csv(f"{LANDING_PATH}/reference/products.csv")
        .select("sku", "product_name", "category")
    )


@dp.materialized_view(
    name="dim_outlets",
    comment="Outlet list from the reference files",
)
def dim_outlets():
    return (
        spark.read.option("header", "true")
        .csv(f"{LANDING_PATH}/reference/outlets.csv")
        .select("outlet_id", "outlet_name", "region", "channel")
    )