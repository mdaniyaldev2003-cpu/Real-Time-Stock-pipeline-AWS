"""Fetch Finnhub stock quotes and publish JSON records to Kafka.

Run from the project root:
    python -m producers.kafka_producer_finnhub
"""
from __future__ import annotations

import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger("finnhub-producer")

API_KEY = os.getenv("FINNHUB_API_KEY", "").strip()
SYMBOLS = [s.strip().upper() for s in os.getenv("STOCK_SYMBOLS", "AAPL,MSFT,GOOGL").split(",") if s.strip()]
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "stock_prices")
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
FETCH_INTERVAL_SECONDS = max(1, int(os.getenv("FETCH_INTERVAL_SECONDS", "10")))


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[item.strip() for item in KAFKA_BROKER.split(",")],
        value_serializer=lambda value: json.dumps(value, separators=(",", ":")).encode("utf-8"),
        acks="all",
        retries=5,
        linger_ms=100,
        request_timeout_ms=30000,
        max_block_ms=30000,
    )


def fetch_stock_price(session: requests.Session, symbol: str) -> dict | None:
    response = session.get(
        "https://finnhub.io/api/v1/quote",
        params={"symbol": symbol, "token": API_KEY},
        timeout=(5, 15),
    )
    response.raise_for_status()
    payload = response.json()
    current_price = payload.get("c")
    if current_price in (None, 0, 0.0):
        LOG.warning("No current quote returned for %s: %s", symbol, payload)
        return None

    return {
        "symbol": symbol,
        "price": payload.get("c"),
        "change": payload.get("d"),
        "change_percent": payload.get("dp"),
        "high": payload.get("h"),
        "low": payload.get("l"),
        "open": payload.get("o"),
        "previous_close": payload.get("pc"),
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def main() -> None:
    if not API_KEY or API_KEY == "REPLACE_WITH_YOUR_FINNHUB_API_KEY":
        raise SystemExit("Set FINNHUB_API_KEY in the project .env file before running the producer.")
    if not SYMBOLS:
        raise SystemExit("STOCK_SYMBOLS is empty. Add at least one stock ticker to .env.")

    producer = build_producer()
    session = requests.Session()
    LOG.info("Producer started; topic=%s brokers=%s symbols=%s", KAFKA_TOPIC, KAFKA_BROKER, SYMBOLS)
    try:
        while True:
            for symbol in SYMBOLS:
                try:
                    record = fetch_stock_price(session, symbol)
                    if record:
                        future = producer.send(KAFKA_TOPIC, value=record)
                        metadata = future.get(timeout=30)
                        LOG.info("Published %s to %s partition=%s offset=%s", symbol, metadata.topic, metadata.partition, metadata.offset)
                except requests.RequestException as exc:
                    LOG.exception("Finnhub request failed for %s: %s", symbol, exc)
                except KafkaError as exc:
                    LOG.exception("Kafka publish failed for %s: %s", symbol, exc)
                time.sleep(FETCH_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        LOG.info("Stopping producer...")
    finally:
        session.close()
        producer.flush(timeout=10)
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
