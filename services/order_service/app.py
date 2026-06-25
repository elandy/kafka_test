from kafka import KafkaProducer
import json
from uuid import uuid4

from shared.models.order import OrderCreated

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

def create_order(customer_id: str, total_amount: float):
    event = OrderCreated(
        event_type="OrderCreated",
        order_id=str(uuid4()),
        customer_id=customer_id,
        total_amount=total_amount
    )

    producer.send(
        "orders.events",
        key=event.order_id,
        value=event.model_dump_json().encode("utf-8")
    )

    producer.flush()

    return event

if __name__ == "__main__":
    customers = ["cust-1", "cust-2", "cust-3", "cust-4"]

    for i in range(20):
        create_order(customers[i % len(customers)], 100 + i)