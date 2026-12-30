
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, sum as spark_sum
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)

import psycopg2
from psycopg2.extras import execute_values

# 1. Define order event schema
order_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("entity_id", StringType(), True),
    StructField("schema_version", IntegerType(), True),
    StructField("producer", StringType(), True),

    StructField("payload", StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", StringType(), True),
        StructField("total_amount", StringType(), True),
        StructField("currency", StringType(), True)
    ]), True)
])


# 2. Create Spark session
spark = (
    SparkSession.builder
    .appName("shopstream-orders")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 3. Read events from Kafka
orders_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
)


# 4. Parse JSON
parsed_orders = (
    orders_stream
    .select(
        from_json(
            col("value").cast("string"),
            order_schema
        ).alias("event")
    )
    .select(
        col("event.event_id").alias("event_id"),
        col("event.event_type").alias("event_type"),
        col("event.event_time").alias("event_time"),
        col("event.payload.order_id").alias("order_id"),
        col("event.payload.customer_id").alias("customer_id"),
        col("event.payload.product_id").alias("product_id"),
        col("event.payload.quantity").alias("quantity"),
        col("event.payload.unit_price").alias("unit_price"),
        col("event.payload.total_amount").alias("total_amount"),
        col("event.payload.currency").alias("currency")
    )
)

# convert event_time into timestamp
orders_with_timestamp = (
    parsed_orders.filter(col("event_type") == "order_created")
    .withColumn(
        "event_ts",
        to_timestamp(col("event_time"))
    )
)

# calculate order count and revenue per 5-minute window
order_metrics = (
    orders_with_timestamp
    .withWatermark("event_ts", "10 minutes")
    .groupBy(
        window(col("event_ts"), "5 minutes")
    )
    .agg(
        count("*").alias("order_count"),
        spark_sum(
            col("total_amount").cast("decimal(14,2)")
        ).alias("total_revenue")
    )
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("order_count"),
        col("total_revenue")
    )
)

def write_metrics_to_postgres(batch_df, batch_id):

    row_count = batch_df.count()

    print(f"[METRICS] Batch {batch_id}: {row_count} rows")

    if row_count == 0:
        return

    batch_df.show(truncate=False)

    rows = [
        (
            row.window_start,
            row.window_end,
            row.order_count,
            row.total_revenue
        )
        for row in batch_df.collect()
    ]

    conn = psycopg2.connect(
        host="localhost",
        port=5436,
        database="shopstream",
        user="shopstream",
        password="shopstream_dev"
    )

    try:
        with conn:
            with conn.cursor() as cursor:
                execute_values(
                    cursor,
                    """
                    INSERT INTO order_metrics_5m (
                        window_start,
                        window_end,
                        order_count,
                        total_revenue
                    )
                    VALUES %s
                    ON CONFLICT (window_start, window_end)
                    DO UPDATE SET
                        order_count = EXCLUDED.order_count,
                        total_revenue = EXCLUDED.total_revenue;
                    """,
                    rows
                )

        print(f"[METRICS] Batch {batch_id} saved successfully.")

    finally:
        conn.close()

# 5. Write each micro-batch to PostgreSQL
def write_to_postgres(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    (
        batch_df.write
        .format("jdbc")
        .option(
            "url",
            "jdbc:postgresql://localhost:5436/shopstream?stringtype=unspecified"
        )
        .option("dbtable", "processed_orders")
        .option("user", "shopstream")
        .option("password", "shopstream_dev")
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )

    print(f"Batch {batch_id} written to PostgreSQL")


# 1. Store processed orders in PostgreSQL
orders_query = (
    parsed_orders.writeStream
    .foreachBatch(write_to_postgres)
    .option(
        "checkpointLocation",
        "checkpoints/orders-to-postgres"
    )
    .start()
)


# 2. Store 5-minute analytics in PostgreSQL
metrics_query = (
    order_metrics.writeStream
    .outputMode("update")
    .foreachBatch(write_metrics_to_postgres)
    .option(
        "checkpointLocation",
        "checkpoints/order-metrics-5m"
    )
    .trigger(processingTime="5 seconds")
    .start()
)


# Keep both queries running
spark.streams.awaitAnyTermination()

spark.stop()
