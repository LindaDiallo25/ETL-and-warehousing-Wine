"""Kafka consumer — batches events into Snowflake RAW and merges into DWH."""

import json
import time
from collections import deque

import pandas as pd
from kafka import KafkaConsumer

from python.config import BATCH_SECONDS, BATCH_SIZE, KAFKA_BOOTSTRAP, KAFKA_TOPIC_NAME
from python.load_snowflake import get_snowflake_connection, load_raw_events, merge_order_status, load_dlq_error


def build_consumer(
    topic: str = KAFKA_TOPIC_NAME,
    bootstrap_servers: str = KAFKA_BOOTSTRAP,
    group_id: str = "snowflake_loader",
) -> KafkaConsumer:
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id=group_id,
    )


def event_to_row(evt: dict) -> dict:
    """Simple Data Quality check"""
    required_keys = ["event_id", "order_id", "customer_id", "new_status", "status_ts"]
    for key in required_keys:
        if key not in evt or evt[key] is None:
            raise ValueError(f"Missing field: '{key}'")
    return {
        "EVENT_ID": str(evt["event_id"]),
        "ORDER_ID": int(evt["order_id"]),
        "CUSTOMER_ID": int(evt["customer_id"]),
        "NEW_STATUS": str(evt["new_status"]),
        "STATUS_TS": evt["status_ts"],
        "SOURCE": evt.get("source", "order_service"),
    }


def flush_batch(conn, buffer: deque) -> int:
    if not buffer:
        return 0
    df = pd.DataFrame(list(buffer))
    rows = load_raw_events(conn, df)
    merge_order_status(conn)
    buffer.clear()
    return rows


def consume_loop(
    consumer: KafkaConsumer | None = None,
    conn=None,
    batch_size: int = BATCH_SIZE,
    batch_seconds: int = BATCH_SECONDS,
) -> None:
    consumer = consumer or build_consumer()
    conn = conn or get_snowflake_connection()
    buffer: deque = deque()
    last_flush = time.time()

    print(f"Consuming from '{KAFKA_TOPIC_NAME}' → Snowflake. Ctrl+C to stop.")
    try:
        for msg in consumer:
            try:
                # Validation Data Quality
                clean_row = event_to_row(msg.value)
                buffer.append(clean_row)
            except Exception as dq_err:
                # Si le message est pourri, on l'envoie dans la Dead Letter Queue
                load_dlq_error(conn, str(msg.value), str(dq_err))
                continue
            
            if len(buffer) >= batch_size or (time.time() - last_flush) >= batch_seconds:
                flushed = flush_batch(conn, buffer)
                last_flush = time.time()
                print(f"Flushed {flushed} events at {last_flush}")
    except KeyboardInterrupt:
        pass
    finally:
        if buffer:
           flush_batch(conn, buffer)
        conn.close()


if __name__ == "__main__":
    consume_loop()
