from kafka import KafkaConsumer, KafkaProducer
import json
import time
import random

KAFKA_BROKER = "localhost:9092"

consumer = KafkaConsumer(
    "orders.events",
    bootstrap_servers=KAFKA_BROKER,
    group_id="inventory-service",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

def reserve_stock(order):
    time.sleep(0.5)  # simulate DB / warehouse latency

    status = random.choice(["RESERVED", "OUT_OF_STOCK"])

    return {
        "order_id": order["order_id"],
        "inventory_status": status
    }

for msg in consumer:
    event = msg.value

    if event["event_type"] != "OrderCreated":
        continue

    print("INVENTORY processing:", event["order_id"])

    result = reserve_stock(event)

    producer.send(
        "inventory.events",
        key=event["order_id"],
        value={
            "event_type": "InventoryReserved",
            "order_id": result["order_id"],
            "inventory_status": result["inventory_status"],
            "event_id": str(time.time())
        }
    )

    producer.flush()

    print("INVENTORY done:", result)