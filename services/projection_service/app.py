from kafka import KafkaConsumer
import json
from db import get_conn, init_db
from projection import (
    upsert_order_created,
    update_payment,
    update_inventory,
    update_notification
)

KAFKA_BROKER = "localhost:9092"

init_db()

conn = get_conn()
consumer = KafkaConsumer(
    "orders.events",
    "payments.events",
    "inventory.events",
    "notifications.events",
    bootstrap_servers=KAFKA_BROKER,
    group_id="projection-service",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

for msg in consumer:
    event = msg.value
    event_type = event.get("event_type")

    if event_type == "OrderCreated":
        upsert_order_created(conn, event)

    elif event_type == "PaymentProcessed":
        update_payment(conn, event)

    elif event_type == "InventoryReserved":
        update_inventory(conn, event)

    elif event_type == "NotificationSent":
        update_notification(conn, event)

    conn.commit()

    print("PROJECTED:", event_type, event["order_id"])