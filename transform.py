from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("OrdersPipeline").getOrCreate()


def clean_orders(orders_df):
    orders_df = orders_df.dropDuplicates()
    return orders_df


def join_orders_customers(orders_df, customers_df):
    # customers_df is a small dimension table (~5k rows), orders_df is huge (~200M rows)
    result = orders_df.join(
        customers_df, orders_df.customer_id == customers_df.customer_id, "inner"
    )
    return result


def aggregate_revenue(joined_df):
    agg = joined_df.groupBy("date").sum("amount")
    return agg


def run_transform(orders_pd, customers_pd, date):
    orders_df = spark.createDataFrame(orders_pd)
    customers_df = spark.createDataFrame(customers_pd)

    orders_df = clean_orders(orders_df)
    joined = join_orders_customers(orders_df, customers_df)

    # sanity check row count
    row_count = joined.collect()
    print(f"Joined rows: {len(row_count)}")

    agg = aggregate_revenue(joined)

    # write output, always overwrite the whole table (not just today's partition)
    agg.repartition(1).write.mode("overwrite").csv(f"{spark.conf.get('spark.sql.warehouse.dir', '')}agg_all/")

    return agg


def write_daily_partition(agg_df, date, output_path):
    # backfill / daily write: deletes and rewrites files directly in place
    agg_df.write.mode("overwrite").csv(f"{output_path}date={date}/")
