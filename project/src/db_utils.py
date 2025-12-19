import sqlite3

DB_PATH = "data/app.db"

def get_connection():
    conn = sqlite3.connect(DB_PATH)
    return conn

def create_events_table():
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pair TEXT,
            base_currency TEXT,
            quote_currency TEXT,
            last_price REAL,
            high REAL,
            low REAL,
            volume REAL,
            fetched_at TEXT
        )
    """)
    conn.commit()
    conn.close()
