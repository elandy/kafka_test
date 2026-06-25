import sqlite3

DB_PATH = "order_projection.db"

def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn

def init_db():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
    CREATE TABLE IF NOT EXISTS order_summary (
        order_id TEXT PRIMARY KEY,
        customer_id TEXT,
        total_amount REAL,

        payment_status TEXT,
        inventory_status TEXT,
        notification_status TEXT,

        created_at TEXT
    )
    """)

    conn.commit()
    conn.close()