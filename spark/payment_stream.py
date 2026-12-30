from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

import psycopg2
from psycopg2.extras import execute_values


payment_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("entity_id", StringType(), True),
    StructField("schema_version", StringType(), True),
    StructField("producer", StringType(), True),

    StructField("payload", StructType([
        StructField("payment_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("amount", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("payment_status", StringType(), True)
    ]), True)
])

# 2. Create Spark session
spark = (
    SparkSession.builder
    .appName("shopstream-payments")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.local.dir", "./.spark-local")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 3. Read payment events from Kafka
payments_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "payments")
    .option("startingOffsets", "earliest")
    .load()
)


# 4. Parse JSON messages
parsed_payments = (
    payments_stream
    .select(
        from_json(
            col("value").cast("string"),
            payment_schema
        ).alias("event")
    )
    .select(
        col("event.event_id").alias("event_id"),
        col("event.event_type").alias("event_type"),
        col("event.event_time").alias("event_time"),
        col("event.payload.payment_id").alias("payment_id"),
        col("event.payload.order_id").alias("order_id"),
        col("event.payload.amount").alias("amount"),
        col("event.payload.currency").alias("currency"),
        col("event.payload.payment_method").alias("payment_method"),
        col("event.payload.payment_status").alias("payment_status")
    )
)

# 5. Write payment events to PostgreSQL
def write_payments_to_postgres(batch_df, batch_id):

    rows = [
        (
            row.event_id,
            row.event_type,
            row.event_time,
            row.payment_id,
            row.order_id,
            row.amount,
            row.currency,
            row.payment_method,
            row.payment_status
        )
        for row in batch_df.collect()
    ]

    if not rows:
        return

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
                    INSERT INTO payment_events (
                        event_id,
                        event_type,
                        event_time,
                        payment_id,
                        order_id,
                        amount,
                        currency,
                        payment_method,
                        payment_status
                    )
                    VALUES %s
                    ON CONFLICT DO NOTHING;
                    """,
                    rows,
                    template="""
                    (
                        %s::uuid,
                        %s,
                        %s::timestamptz,
                        %s,
                        %s,
                        %s::numeric,
                        %s,
                        %s,
                        %s
                    )
                    """
                )

        print(f"Payment batch {batch_id} saved.")

    finally:
        conn.close()


# 6. Start streaming query
query = (
    parsed_payments.writeStream
    .foreachBatch(write_payments_to_postgres)
    .option(
        "checkpointLocation",
        "checkpoints/payments-to-postgres"
    )
    .start()
)

query.awaitTermination()

spark.stop()
