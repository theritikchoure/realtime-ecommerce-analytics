
import json
import uuid
import random

from datetime import datetime, timezone

from kafka import KafkaProducer


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8")
)

products = ["PROD-101", "PROD-102", "PROD-103", "PROD-104"]
customers = ["CUS-501", "CUS-502", "CUS-503", "CUS-504"]
prices = [199.00, 499.00, 799.00, 1299.00]

try:
    for i in range(10):
        order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
        quantity = random.randint(1, 4)
        unit_price = random.choice(prices);

        order_event = {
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
                "total_amount": f"{quantity*unit_price:.2f}",
                "currency": "INR"
            }
        }

        metadata = producer.send(
            topic="orders",
            key=order_id,
            value=order_event,
        ).get(timeout=10)

        print(f"Published order: {order_id}, offset: {metadata.offset}")
        
finally:
    producer.flush()
    producer.close()