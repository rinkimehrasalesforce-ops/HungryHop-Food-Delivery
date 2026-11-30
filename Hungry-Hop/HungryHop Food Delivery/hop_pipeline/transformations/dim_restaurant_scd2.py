# ============================================================
# R3 — SCD2 restaurant history
# Target: hop.silver.dim_restaurant_scd2
#
# Restaurant changes (zone, rating, is_active, ...) reach us as a
# CDC feed in hop.raw.restaurant (op = INSERT / UPDATE,
# op_ts = when the change happened). The feed arrives out of order,
# so Auto CDC sequences every change by op_ts and builds one row
# per version: valid [__START_AT, __END_AT), open version has
# __END_AT IS NULL.
# ============================================================

from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("catalog")

SOURCE_TABLE = f"{catalog}.raw.restaurant"


@dp.temporary_view()
def restaurant_changes():
    """Standardize the bronze restaurant CDC feed before Auto CDC."""

    return (
        spark.readStream.table(SOURCE_TABLE)
        .select(
            F.trim(F.col("restaurant_id").cast("STRING")).alias("restaurant_id"),
            F.trim(F.col("name").cast("STRING")).alias("name"),
            F.trim(F.col("cuisine").cast("STRING")).alias("cuisine"),
            F.trim(F.col("zone_id").cast("STRING")).alias("zone_id"),
            F.col("rating").cast("DOUBLE").alias("rating"),
            F.col("is_active").cast("BOOLEAN").alias("is_active"),
            # op_ts is an ISO string in bronze;
            # __START_AT / __END_AT must be TIMESTAMP
            F.expr("try_to_timestamp(op_ts)").alias("op_ts"),
        )
        .where(F.col("restaurant_id").isNotNull() & F.col("op_ts").isNotNull())
    )


dp.create_streaming_table(
    name="dim_restaurant_scd2",
    comment=(
        "SCD2 history of restaurant attributes. One row per version: "
        "version valid from __START_AT up to but not including __END_AT; "
        "the open (current) version has __END_AT IS NULL."
    ),
)

dp.create_auto_cdc_flow(
    target="dim_restaurant_scd2",
    source="restaurant_changes",
    keys=["restaurant_id"],
    sequence_by="op_ts",
    stored_as_scd_type=2,
    except_column_list=["op_ts"],
)
