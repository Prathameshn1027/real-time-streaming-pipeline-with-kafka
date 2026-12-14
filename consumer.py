# consumer.py — Reads events from Kafka, applies ETL transformations, and loads results

import json
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

import config


def create_consumer():
    """Create and return a KafkaConsumer subscribed to the configured topic."""
    try:
        consumer = KafkaConsumer(
            config.TOPIC_NAME,
            bootstrap_servers=config.KAFKA_BROKER,
            auto_offset_reset="earliest",       # Read from beginning if no offset stored
            enable_auto_commit=True,
            group_id="etl-consumer-group",
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        print(f"[CONSUMER] Connected to Kafka at {config.KAFKA_BROKER}")
        print(f"[CONSUMER] Subscribed to topic '{config.TOPIC_NAME}'")
        return consumer
    except NoBrokersAvailable:
        print(f"[CONSUMER] ERROR: Could not connect to Kafka broker at {config.KAFKA_BROKER}")
        print("[CONSUMER] Make sure Kafka is running. See README for Docker setup instructions.")
        raise


# ── ETL Functions ────────────────────────────────────────────────────────────

def extract(raw_message):
    """
    EXTRACT — Pull the raw event value from the Kafka message.
    Returns the event dict (already deserialized by KafkaConsumer).
    """
    return raw_message.value


def transform(event):
    """
    TRANSFORM — Clean and enrich the raw event.
    - Normalize event_type to lowercase
    - Flag high-value purchases
    - Add a processed_at timestamp
    - Rename original timestamp field for clarity
    Returns the transformed event dict, or None if the event should be filtered out.
    """
    transformed = {
        "user_id": event.get("user_id"),
        "event_type": event.get("event_type", "").lower(),
        "amount": event.get("amount", 0),
        "page": event.get("page", "unknown"),
        "original_timestamp": event.get("timestamp"),
        "processed_at": datetime.now(timezone.utc).isoformat(),
        "is_high_value": event.get("amount", 0) >= config.HIGH_VALUE_THRESHOLD,
    }

    # Filter: skip events with missing user_id
    if not transformed["user_id"]:
        return None

    return transformed


def load(event):
    """
    LOAD — Output the final transformed event.
    Only fully logs events matching LOAD_EVENT_TYPES; others get a summary line.
    """
    etype = event.get("event_type", "")

    if etype in config.LOAD_EVENT_TYPES:
        print(
            f"[CONSUMER] Loaded : user={event['user_id']} | "
            f"type={etype} | "
            f"amount=${event['amount']:.2f} | "
            f"high_value={event['is_high_value']} | "
            f"processed_at={event['processed_at']}"
        )
    else:
        print(
            f"[CONSUMER] Skipped (not in load targets): "
            f"user={event['user_id']} | type={etype}"
        )


# ── Main Pipeline ────────────────────────────────────────────────────────────

def run_consumer():
    consumer = create_consumer()
    processed = 0
    loaded = 0

    print("[CONSUMER] Waiting for messages... Press Ctrl+C to stop.\n")

    try:
        for message in consumer:
            # --- EXTRACT ---
            raw_event = extract(message)
            print(f"[CONSUMER] Raw     : {json.dumps(raw_event)}")

            # --- TRANSFORM ---
            transformed_event = transform(raw_event)
            if transformed_event is None:
                print("[CONSUMER] Filtered: event dropped during transform (missing user_id)")
                continue

            print(f"[CONSUMER] Transformed: {json.dumps(transformed_event)}")
            processed += 1

            # --- LOAD ---
            load(transformed_event)
            if transformed_event["event_type"] in config.LOAD_EVENT_TYPES:
                loaded += 1

            print()  # blank line between events for readability

    except KeyboardInterrupt:
        print("\n[CONSUMER] Stopped by user.")
    finally:
        consumer.close()
        print(f"[CONSUMER] Done. Events processed: {processed} | Events loaded: {loaded}")


if __name__ == "__main__":
    run_consumer()