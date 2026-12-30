
import json
import uuid
import random
import time

from datetime import datetime, timezone

import psycopg2
from kafka import KafkaProducer


TOTAL_ORDERS = 2000
RUN_ID = uuid.uuid4().hex[:8].upper()

ORDER_PREFIX = f"ORD-LOAD-{RUN_ID}"


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8")
)


products = ["PROD-101", "PROD-102", "PROD-103", "PROD-104"]
customers = ["CUS-501", "CUS-502", "CUS-503", "CUS-504"]
prices = [199, 499, 799, 1299]

futures = []

print(f"Generating {TOTAL_ORDERS} orders...")

start_time = time.perf_counter()

try:
    for i in range(TOTAL_ORDERS):

        order_id = f"{ORDER_PREFIX}-{i:05d}"

        quantity = random.randint(1, 4)
        unit_price = random.choice(prices)

        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": "order_created",
            "event_time": datetime.now(timezone.utc).isoformat(),
            "entity_id": order_id,
            "schema_version": 1,
            "producer": "order-service",
            "payload": {
                "order_id": order_id,
                "customer_id": random.choice(customers),
                "product_id": random.choice(products),
                "quantity": quantity,
                "unit_price": f"{unit_price:.2f}",
                "total_amount": f"{quantity * unit_price:.2f}",
                "currency": "INR"
            }
        }

        future = producer.send(
            "orders",
            key=order_id,
            value=event
        )

        futures.append(future)

    producer.flush()

    # Ensure all messages were successfully acknowledged
    for future in futures:
        future.get(timeout=30)

finally:
    producer.close()


producer_time = time.perf_counter() - start_time

print(f"\nPublished {TOTAL_ORDERS} orders.")
print(f"Kafka publishing time: {producer_time:.2f} seconds")
print(f"Producer throughput: {TOTAL_ORDERS / producer_time:.2f} events/sec")


# Wait until all orders reach PostgreSQL
print("\nWaiting for Spark to process all orders...")

db_start = time.perf_counter()
deadline = db_start + 180

conn = psycopg2.connect(
    host="localhost",
    port=5436,
    database="shopstream",
    user="shopstream",
    password="shopstream_dev"
)

try:
    while time.perf_counter() < deadline:

        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM processed_orders
                WHERE order_id LIKE %s
                """,
                (f"{ORDER_PREFIX}-%",)
            )

            processed_count = cursor.fetchone()[0]

        print(
            f"\rProcessed: {processed_count}/{TOTAL_ORDERS}",
            end="",
            flush=True
        )

        if processed_count == TOTAL_ORDERS:
            break

        time.sleep(1)

finally:
    conn.close()


total_time = time.perf_counter() - start_time

print("\n")

if processed_count == TOTAL_ORDERS:
    print("All orders successfully processed!")

    print(
        f"End-to-end processing time: {total_time:.2f} seconds"
    )

    print(
        f"End-to-end throughput: {TOTAL_ORDERS / total_time:.2f} events/sec"
    )
else:
    print(
        f"Timeout! Only {processed_count}/{TOTAL_ORDERS} orders processed."
    )

print(f"\nTest order prefix: {ORDER_PREFIX}")
