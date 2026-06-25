from kafka import KafkaConsumer, KafkaProducer
import json
import time
import random

KAFKA_BROKER = "localhost:9092"

consumer = KafkaConsumer(
    "orders.events",
    bootstrap_servers=KAFKA_BROKER,
    group_id="payment-service",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

def process_payment(order):
    time.sleep(1)  # simulate external system latency

    status = random.choice(["SUCCESS", "FAILED"])

    return {
        "order_id": order["order_id"],
        "payment_status": status
    }

for msg in consumer:
    event = msg.value

    if event["event_type"] != "OrderCreated":
        continue

    print("PAYMENT processing:", event["order_id"])

    result = process_payment(event)

    producer.send(
        "payments.events",
        key=event["order_id"],
        value={
            "event_type": "PaymentProcessed",
            "event_id": str(random.uuid4()) if hasattr(random, "uuid4") else str(time.time()),
            "order_id": result["order_id"],
            "payment_status": result["payment_status"]
        }
    )

    producer.flush()

    print("PAYMENT done:", result)