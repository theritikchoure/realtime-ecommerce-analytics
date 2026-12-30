
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)

import psycopg2
from psycopg2.extras import execute_values

# 1. Define inventory event schema
inventory_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("entity_id", StringType(), True),
    StructField("schema_version", IntegerType(), True),
    StructField("producer", StringType(), True),

    StructField("payload", StructType([
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True)
    ]), True)
])

# 2. Create Spark session
spark = (
    SparkSession.builder
    .appName("shopstream-inventory")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.local.dir", "./.spark-local")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# 3. Read inventory events from Kafka
inventory_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "inventory")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Parse JSON messages
parsed_inventory = (
    inventory_stream
    .select(
        from_json(
            col("value").cast("string"),
            inventory_schema
        ).alias("event")
    )
    .select(
        col("event.event_id").alias("event_id"),
        col("event.event_type").alias("event_type"),
        col("event.event_time").alias("event_time"),
        col("event.payload.product_id").alias("product_id"),
        col("event.payload.quantity").alias("quantity")
    )
)


# 5. Write inventory events to PostgreSQL
def write_inventory_to_postgres(batch_df, batch_id):

    rows = [
        (
            row.event_id,
            row.event_type,
            row.event_time,
            row.product_id,
            row.quantity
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
                    INSERT INTO inventory_events (
                        event_id,
                        event_type,
                        event_time,
                        product_id,
                        quantity
                    )
                    VALUES %s
                    ON CONFLICT (event_id) DO NOTHING;
                    """,
                    rows,
                    template="""
                    (
                        %s::uuid,
                        %s,
                        %s::timestamptz,
                        %s,
                        %s
                    )
                    """
                )

        print(f"Inventory batch {batch_id} saved.")

    finally:
        conn.close()



# 6. Start streaming query
query = (
    parsed_inventory.writeStream
    .foreachBatch(write_inventory_to_postgres)
    .option(
        "checkpointLocation",
        "checkpoints/inventory-to-postgres"
    )
    .start()
)


query.awaitTermination()

spark.stop()