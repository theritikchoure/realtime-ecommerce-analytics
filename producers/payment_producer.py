import json
import uuid

import random
from datetime import timezone, datetime

import psycopg2
from kafka import KafkaProducer


# Fetch existing orders from PostgreSQL
conn = psycopg2.connect(
    host="localhost",
    port=5436,
    database="shopstream",
    user="shopstream",
    password="shopstream_dev"
)


try:
    with conn.cursor() as cursor:
        cursor.execute(
        """
            SELECT order_id, total_amount, currency
            FROM processed_orders
            WHERE event_type = 'order_created'
            ORDER BY event_time DESC
            LIMIT 10    
        """
        )

        orders = cursor.fetchall()

finally:
    conn.close()


if not orders:
    raise RuntimeError("No orders found in PostgreSQL.")

# create kafka producer
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8")
)

payment_methods = ["UPI", "CREDIT_CARD", "DEBIT_CARD", "NET_BANKING"]


try:
    for order_id, amount, currency in orders:

        payment_id = f"PAY-{uuid.uuid4().hex[:12].upper()}"

        status = random.choice(["success", "failed"])

        event_type = (
            "payment_success"
            if status == "success"
            else "payment_failed"
        )

        payment_event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "event_time": datetime.now(timezone.utc).isoformat(),
            "entity_id": payment_id,
            "schema_version": 1,
            "producer": "payment-service",
            "payload": {
                "payment_id": payment_id,
                "order_id": order_id,
                "amount": str(amount),
                "currency": currency.strip(),
                "payment_method": random.choice(payment_methods),
                "payment_status": status
            }
        }

        metadata = producer.send(
            topic="payments",
            key=order_id,
            value=payment_event
        ).get(timeout=10)

        print(
            f"Payment {payment_id} | "
            f"Order {order_id} | "
            f"Status {status} | "
            f"Offset {metadata.offset}"
        )

finally:
    producer.flush()
    producer.close()