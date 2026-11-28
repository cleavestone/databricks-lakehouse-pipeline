from pyspark import pipelines as dp
from pyspark.sql import functions as F

RULES = {
    "order_id_present": "order_id IS NOT NULL",
    "outlet_id_present": "outlet_id IS NOT NULL",
    "sku_present": "sku IS NOT NULL",
    "quantity_positive": "quantity IS NOT NULL AND quantity > 0",
    "unit_price_positive": "unit_price IS NOT NULL AND unit_price > 0",
    "order_ts_present": "order_ts IS NOT NULL",
}

IS_VALID = " AND ".join(f"({rule})" for rule in RULES.values())


@dp.temporary_view(
    name="orders_typed",
    comment="Bronze orders cast to proper types; unparseable values become NULL",
)
def orders_typed():
    return spark.readStream.table("bronze_orders").select(
        "order_id",
        "outlet_id",
        "sku",
        F.expr("try_cast(quantity AS INT)").alias("quantity"),
        F.expr("try_cast(unit_price AS DECIMAL(12,2))").alias("unit_price"),
        F.expr("try_cast(order_ts AS TIMESTAMP)").alias("order_ts"),
        "_source_file",
        "_ingested_at",
    )


@dp.table(
    name="orders_validated",
    comment="Orders that pass every data quality rule",
)
@dp.expect_all_or_drop(RULES)
def orders_validated():
    return spark.readStream.table("orders_typed")


@dp.table(
    name="orders_quarantine",
    comment="Orders that failed at least one rule, kept for inspection",
)
def orders_quarantine():
    failed = F.array_compact(
        F.array(*[F.when(~F.expr(rule), F.lit(name)) for name, rule in RULES.items()])
    )
    return (
        spark.readStream.table("orders_typed")
        .where(f"NOT ({IS_VALID})")
        .withColumn("failed_rules", failed)
    )