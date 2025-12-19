import json
import pandas as pd
from kafka import KafkaConsumer
from db_utils import get_connection, create_events_table

KAFKA_TOPIC = "raw_crypto_rates"
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
GROUP_ID = "crypto_cleaner_group"

def consume_messages():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )

    messages = []
    for message in consumer:
        messages.append(message.value)
        if len(messages) >= 1000:  # лимит пакета для памяти
            break

    consumer.close()
    return messages

def clean_and_store(messages):
    if not messages:
        print("[INFO] No new messages")
        return

    df = pd.DataFrame(messages)

    # Очистка
    df = df.dropna(subset=["pair", "last_price"])  # обязательные поля
    df["last_price"] = df["last_price"].astype(float)
    df["high"] = df["high"].astype(float)
    df["low"] = df["low"].astype(float)
    df["volume"] = df["volume"].astype(float)

    # Сохраняем в SQLite
    create_events_table()
    conn = get_connection()
    df.to_sql("events", conn, if_exists="append", index=False)
    conn.close()

    print(f"[OK] Inserted {len(df)} rows into events")

if __name__ == "__main__":
    msgs = consume_messages()
    clean_and_store(msgs)
