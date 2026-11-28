from pyspark import pipelines as dp
from pyspark.sql import functions as F

dp.create_streaming_table(
    name="silver_orders",
    comment="One row per order: newest version wins, duplicates removed",
)

dp.create_auto_cdc_flow(
    target="silver_orders",
    source="orders_validated",
    keys=["order_id"],
    sequence_by=F.col("_ingested_at"),
    stored_as_scd_type=1,
)