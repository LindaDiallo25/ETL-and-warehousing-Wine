"""Kafka producer — streams order status lifecycle events."""

import json
import random
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from kafka import KafkaProducer

from python.config import (
    DATA_DIR,
    KAFKA_BOOTSTRAP_HOST,
    KAFKA_BOOTSTRAP_PORT,
    KAFKA_TOPIC_NAME,
    SALES_CSV,
)

BOOTSTRAP_SERVER = f"{KAFKA_BOOTSTRAP_HOST}:{KAFKA_BOOTSTRAP_PORT}"

STATUSES = [
    ("CREATED", 0.3),
    ("PAID", 0.25),
    ("PACKED", 0.15),
    ("SHIPPED", 0.1),
    ("DELIVERED", 0.05),
    ("CANCELLED", 0.05),
    ("REFUNDED", 0.05),
    ("RETURNED", 0.05),
]
STATUS_SEQUENCE = [s for s, _ in STATUSES if s not in ("CANCELLED", "REFUNDED", "RETURNED")]
TERMINAL_STATUSES = ("CANCELLED", "REFUNDED", "RETURNED")


def build_producer(bootstrap_servers: str = BOOTSTRAP_SERVER) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def make_event(order_id, customer_id, status: str, source: str = "order_service") -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "order_id": order_id,
        "customer_id": customer_id,
        "new_status": status,
        "status_ts": datetime.now(timezone.utc).isoformat(),
        "source": source,
    }


def stream_from_dataframe(
    df: pd.DataFrame,
    producer: KafkaProducer,
    topic: str = KAFKA_TOPIC_NAME,
    delay: float = 0.3,
) -> int:
    """Publish realistic status progressions for each order. Returns event count."""
    event_count = 0
    for _, row in df.iterrows():
        max_idx = random.randint(2, len(STATUS_SEQUENCE))
        for status in STATUS_SEQUENCE[:max_idx]:
            evt = make_event(row.get("id"), row.get("customer_id"), status)
            producer.send(topic, value=evt)
            event_count += 1
            time.sleep(delay)

        if random.random() < 0.15:
            terminal = random.choice(TERMINAL_STATUSES)
            evt = make_event(row.get("id"), row.get("customer_id"), terminal)
            producer.send(topic, value=evt)
            event_count += 1
            time.sleep(delay)

    producer.flush()
    return event_count


if __name__ == "__main__":
    csv_path = SALES_CSV if SALES_CSV else str(DATA_DIR / "ventes_totales.csv")
    orders = pd.read_csv(csv_path)
    prod = build_producer()
    print(f"Producing events to '{KAFKA_TOPIC_NAME}' via {BOOTSTRAP_SERVER} ...")
    total = stream_from_dataframe(orders, prod)
    print(f"Published {total} events.")
