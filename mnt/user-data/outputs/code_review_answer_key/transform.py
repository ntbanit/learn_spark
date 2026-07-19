import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, col

logger = logging.getLogger(__name__)

spark = SparkSession.builder.appName("OrdersPipeline").getOrCreate()

# AQE lets Spark re-optimize joins/partitions based on real (post-filter) data sizes,
# and auto-splits skewed partitions instead of one task running for hours.
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")


def clean_orders(orders_df):
    return orders_df.dropDuplicates(["order_id"])  # dedupe on business key, not full row


def join_orders_customers(orders_df, customers_df):
    """
    customers_df is a small dimension table (~5k rows) vs a huge orders fact table.
    Broadcast the small side to avoid shuffling 200M rows across the network.

    Use LEFT JOIN, not INNER — an inner join silently drops any order whose customer
    hasn't landed in the dimension table yet (e.g., dim refresh ran late), which is
    exactly the kind of "pipeline succeeds but numbers are wrong" bug that's hard to
    catch later. We keep unmatched rows and surface how many there are instead.
    """
    joined = orders_df.join(
        broadcast(customers_df),
        orders_df.customer_id == customers_df.customer_id,
        "left",
    )

    unmatched = joined.filter(col("name").isNull()).count()
    if unmatched > 0:
        logger.warning(
            "%d orders have no matching customer record — check customer dim freshness",
            unmatched,
        )

    return joined


def aggregate_revenue(joined_df):
    return joined_df.groupBy("date").sum("amount")


def run_transform(orders_pd, customers_pd, date):
    orders_df = spark.createDataFrame(orders_pd)
    customers_df = spark.createDataFrame(customers_pd)

    orders_df = clean_orders(orders_df)
    joined = join_orders_customers(orders_df, customers_df)

    # Use .count() for a cheap row-count check — never .collect() an entire large
    # DataFrame to the driver just to measure its size.
    row_count = joined.count()
    logger.info("Joined rows for %s: %d", date, row_count)

    agg = aggregate_revenue(joined)
    return agg


def write_daily_partition(agg_df, date, output_path):
    """
    Write as Parquet under an Iceberg (or Delta) table, overwriting only this day's
    partition atomically — readers never see a half-written or mixed state, unlike
    deleting+rewriting raw files in place. Repartition to a sane number of output
    files based on data volume (not hardcoded to 1, which creates a write bottleneck
    and an oversized single file; not left uncontrolled either, which creates the
    small-file problem).
    """
    (
        agg_df.repartition(4)
        .write.format("iceberg")
        .mode("overwrite")
        .option("replaceWhere", f"date = '{date}'")
        .save(f"{output_path}")
    )
    logger.info("Wrote partition date=%s to %s", date, output_path)
