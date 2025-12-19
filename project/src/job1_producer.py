import json
import time
import requests
from datetime import datetime
from kafka import KafkaProducer

API_URL = "https://api.wazirx.com/api/v2/tickers"
KAFKA_TOPIC = "raw_crypto_rates"
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def fetch_wazirx_data():
    response = requests.get(API_URL, timeout=10)
    response.raise_for_status()
    return response.json()

def run_producer(interval_seconds: int = 60):
    while True:
        try:
            data = fetch_wazirx_data()
            fetched_at = datetime.utcnow().isoformat()

            for pair, info in data.items():
                message = {
                    "pair": pair,
                    "base_currency": pair[:-3],   # пример: 'btc' из 'btcusdt'
                    "quote_currency": pair[-3:],  # пример: 'usdt'
                    "last_price": float(info["last"]),
                    "high": float(info["high"]),
                    "low": float(info["low"]),
                    "volume": float(info["volume"]),
                    "fetched_at": fetched_at
                }

                producer.send(KAFKA_TOPIC, value=message)

            producer.flush()
            print(f"[OK] Sent {len(data)} pairs at {fetched_at}")

        except Exception as e:
            print(f"[ERROR] {e}")

        time.sleep(interval_seconds)

if __name__ == "__main__":
    run_producer()
