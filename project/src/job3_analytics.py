import pandas as pd
from db_utils import get_connection

def create_summary_table():
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS daily_summary (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pair TEXT,
            base_currency TEXT,
            quote_currency TEXT,
            min_price REAL,
            max_price REAL,
            avg_price REAL,
            total_volume REAL,
            record_count INTEGER,
            summary_date TEXT
        )
    """)
    conn.commit()
    conn.close()

def compute_daily_summary():
    conn = get_connection()
    df = pd.read_sql("SELECT * FROM events", conn)

    if df.empty:
        print("[INFO] No data to summarize")
        conn.close()
        return

    df['fetched_date'] = pd.to_datetime(df['fetched_at']).dt.date

    summary_date = df['fetched_date'].max()  # последний день в таблице

    daily_df = (
        df[df['fetched_date'] == summary_date]
        .groupby(['pair', 'base_currency', 'quote_currency'])
        .agg(
            min_price=('last_price', 'min'),
            max_price=('last_price', 'max'),
            avg_price=('last_price', 'mean'),
            total_volume=('volume', 'sum'),
            record_count=('last_price', 'count')
        )
        .reset_index()
    )

    daily_df['summary_date'] = summary_date

    # создаём таблицу если нет
    create_summary_table()

    daily_df.to_sql("daily_summary", conn, if_exists="append", index=False)
    conn.close()

    print(f"[OK] Daily summary for {summary_date} inserted ({len(daily_df)} rows)")

if __name__ == "__main__":
    compute_daily_summary()
