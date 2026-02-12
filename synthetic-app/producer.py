import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

fake = Faker()

EVENT_TYPES = ["page_view", "click", "product_view", "add_to_cart", "purchase"]
DEVICE_TYPES = ["mobile", "desktop", "tablet"]
CATEGORIES = ["electronics", "fashion", "books", "home", "sports", "beauty"]


def kafka_producer_from_env(
    max_attempts: int = 30,
    backoff_seconds: float = 2.0,
) -> KafkaProducer:
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    for attempt in range(1, max_attempts + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                linger_ms=50,
                retries=5,
                request_timeout_ms=5000,
                api_version_auto_timeout_ms=5000,
            )
            if producer.bootstrap_connected():
                return producer
            producer.close()
            raise NoBrokersAvailable()
        except NoBrokersAvailable:
            if attempt == max_attempts:
                raise
            print(
                f"Kafka not ready at {bootstrap_servers}. "
                f"Retry {attempt}/{max_attempts} in {backoff_seconds}s..."
            )
            time.sleep(backoff_seconds)

    raise RuntimeError("Unable to create Kafka producer after retries.")


def build_event(
    user_id: str | None = None,
    product_id: str | None = None,
    event_type: str | None = None,
) -> dict:
    selected_event_type = event_type if event_type in EVENT_TYPES else random.choice(EVENT_TYPES)
    uid = user_id or f"u_{random.randint(1, 5000):05d}"
    pid = product_id or f"p_{random.randint(1, 300):04d}"

    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "user_id": uid,
        "session_id": str(uuid.uuid4())[:12],
        "event_type": selected_event_type,
        "product_id": pid,
        "category": random.choice(CATEGORIES),
        "device_type": random.choice(DEVICE_TYPES),
        "price": round(random.uniform(5.0, 500.0), 2),
        "referrer": fake.domain_name(),
    }


def send_event(producer: KafkaProducer, event: dict, topic: str) -> None:
    producer.send(topic, event)
    producer.flush(timeout=5)


def run_generator() -> None:
    topic = os.getenv("KAFKA_TOPIC", "user_events")
    rate = float(os.getenv("EVENT_RATE_PER_SEC", "20"))
    delay_seconds = 1.0 / max(rate, 1.0)

    producer = kafka_producer_from_env()
    print(f"Streaming synthetic events to topic={topic} rate={rate}/sec")

    while True:
        send_event(producer, build_event(), topic)
        time.sleep(delay_seconds)


if __name__ == "__main__":
    run_generator()
