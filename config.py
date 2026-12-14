# config.py — Shared configuration for the Kafka streaming pipeline

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "user-events"

# Producer settings
EVENT_TYPES = ["PAGE_VIEW", "CLICK", "PURCHASE"]
MIN_DELAY_SECONDS = 1.0
MAX_DELAY_SECONDS = 2.0
TOTAL_EVENTS = 20          # Set to None to run forever

# ETL / Transform settings
HIGH_VALUE_THRESHOLD = 50.0   # Purchases above this are flagged as high-value
LOAD_EVENT_TYPES = {"purchase"}  # Only these event types are "loaded" (printed as final output)