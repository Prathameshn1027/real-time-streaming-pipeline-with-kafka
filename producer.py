# producer.py — Simulates user activity events and publishes them to Kafka

import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

import config


def create_producer():
    """Create and return a KafkaProducer with JSON serialization."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=3,
        )
        print(f"[PRODUCER] Connected to Kafka at {config.KAFKA_BROKER}")
        return producer
    except NoBrokersAvailable:
        print(f"[PRODUCER] ERROR: Could not connect to Kafka broker at {config.KAFKA_BROKER}")
        print("[PRODUCER] Make sure Kafka is running. See README for Docker setup instructions.")
        raise


def generate_event():
    """Generate a single simulated user activity event."""
    event_type = random.choice(config.EVENT_TYPES)
    amount = round(random.uniform(1.0, 200.0), 2) if event_type == "PURCHASE" else 0

    return {
        "user_id": f"u_{random.randint(1000, 9999)}",
        "event_type": event_type,
        "amount": amount,
        "page": random.choice(["/home", "/product", "/cart", "/checkout", "/about"]),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def run_producer():
    producer = create_producer()
    count = 0

    print(f"[PRODUCER] Publishing events to topic '{config.TOPIC_NAME}'...")
    print("[PRODUCER] Press Ctrl+C to stop.\n")

    try:
        while config.TOTAL_EVENTS is None or count < config.TOTAL_EVENTS:
            event = generate_event()

            future = producer.send(config.TOPIC_NAME, value=event)
            future.get(timeout=10)  # Block until the message is sent (or timeout)

            print(f"[PRODUCER] Sent ({count + 1}): {json.dumps(event)}")
            count += 1

            delay = random.uniform(config.MIN_DELAY_SECONDS, config.MAX_DELAY_SECONDS)
            time.sleep(delay)

    except KeyboardInterrupt:
        print("\n[PRODUCER] Stopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"[PRODUCER] Done. Total events sent: {count}")


if __name__ == "__main__":
    run_producer()