from kafka import KafkaConsumer, KafkaProducer
import json
import time

KAFKA_BROKER = "localhost:9092"

consumer = KafkaConsumer(
    "payments.events",
    "inventory.events",
    bootstrap_servers=KAFKA_BROKER,
    group_id="notification-service",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

def send_notification(order_id: str, message: str):
    time.sleep(0.2)
    producer.send(
        "notifications.events",
        key=order_id,
        value={
            "event_type": "NotificationSent",
            "order_id": order_id,
            "notification_status": message,
            "event_id": str(time.time())
        }
    )
    print("NOTIFICATION:", message)

for msg in consumer:
    event = msg.value

    event_type = event.get("event_type")
    order_id = event.get("order_id")
    if event_type == "PaymentProcessed":
        if event["payment_status"] == "SUCCESS":
            send_notification(order_id, f"Payment successful for {event['order_id']}")
        else:
            send_notification(order_id, f"Payment failed for {event['order_id']}")

    elif event_type == "InventoryReserved":
        if event["inventory_status"] == "RESERVED":
            send_notification(order_id, f"Inventory reserved for {event['order_id']}")
        else:
            send_notification(order_id, f"Out of stock for {event['order_id']}")