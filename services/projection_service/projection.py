def upsert_order_created(conn, event):
    conn.execute("""
    INSERT INTO order_summary (
        order_id,
        customer_id,
        total_amount,
        created_at
    )
    VALUES (?, ?, ?, ?)
    ON CONFLICT(order_id) DO UPDATE SET
        customer_id=excluded.customer_id,
        total_amount=excluded.total_amount
    """, (
        event["order_id"],
        event["customer_id"],
        event["total_amount"],
        event["occurred_at"]
    ))

def update_payment(conn, event):
    conn.execute("""
    INSERT INTO order_summary (order_id, payment_status)
    VALUES (?, ?)
    ON CONFLICT(order_id) DO UPDATE SET
        payment_status = excluded.payment_status
    """, (
        event["order_id"],
        event["payment_status"]
    ))

def update_inventory(conn, event):
    conn.execute("""
    INSERT INTO order_summary (order_id, inventory_status)
    VALUES (?, ?)
    ON CONFLICT(order_id) DO UPDATE SET
        inventory_status = excluded.inventory_status
    """, (
        event["order_id"],
        event["inventory_status"]
    ))

def update_notification(conn, event):
    conn.execute("""
    INSERT INTO order_summary (order_id, notification_status)
    VALUES (?, ?)
    ON CONFLICT(order_id) DO UPDATE SET
        notification_status = excluded.notification_status
    """, (
        event["order_id"],
        "SENT"
    ))