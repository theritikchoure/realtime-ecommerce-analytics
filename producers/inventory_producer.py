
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

event_types = [
    "stock_added",
    "stock_reserved",
    "stock_released"
]


try:
    for i in range(10):

        product_id = random.choice(products)
        event_type = random.choice(event_types)
        quantity = random.randint(1, 20)

        inventory_event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "event_time": datetime.now(timezone.utc).isoformat(),
            "entity_id": product_id,
            "schema_version": 1,
            "producer": "inventory-service",
            "payload": {
                "product_id": product_id,
                "quantity": quantity
            }
        }

        metadata = producer.send(
            topic="inventory",
            key=product_id,
            value=inventory_event
        ).get(timeout=10)

        print(
            f"Product: {product_id} | "
            f"Event: {event_type} | "
            f"Quantity: {quantity} | "
            f"Offset: {metadata.offset}"
        )

finally:
    producer.flush()
    producer.close()
