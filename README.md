# Real-Time Streaming Pipeline with Kafka

A beginner-to-intermediate portfolio project demonstrating a real-time event streaming pipeline using **Apache Kafka** and **Python**. A producer simulates user activity events, publishes them to a Kafka topic, and a consumer reads, transforms, and logs the processed events — showcasing a basic ETL (Extract, Transform, Load) pattern.

## Project Structure

```
kafka-streaming-pipeline/
├── README.md
├── requirements.txt
├── producer.py        # Simulates and publishes events to Kafka
├── consumer.py        # Reads, transforms, and logs events from Kafka
└── config.py          # Shared configuration constants
```

## Skills Demonstrated

- **Python** — data simulation, JSON serialization, event-driven logic
- **Apache Kafka** — topic creation, producer/consumer patterns
- **ETL** — extracting raw events, transforming fields, loading to output (console/log)
- **kafka-python** library usage

## Prerequisites

1. **Python 3.8+**
2. **Apache Kafka** running locally (or via Docker)

### Quick Kafka Setup with Docker

```bash
docker network create kafka-net

docker run -d --name zookeeper --network kafka-net \
  -e ZOOKEEPER_CLIENT_PORT=2181 \
  confluentinc/cp-zookeeper:7.4.0

docker run -d --name kafka --network kafka-net \
  -e KAFKA_BROKER_ID=1 \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -p 9092:9092 \
  confluentinc/cp-kafka:7.4.0
```

Wait about 10–15 seconds for Kafka to start before running the scripts.

## Installation

```bash
git clone https://github.com/your-username/kafka-streaming-pipeline.git
cd kafka-streaming-pipeline
pip install -r requirements.txt
```

## Running the Pipeline

Open **two terminal windows**.

**Terminal 1 — Start the Consumer first:**
```bash
python consumer.py
```

**Terminal 2 — Start the Producer:**
```bash
python producer.py
```

You will see the producer publishing events and the consumer reading, transforming, and printing them in near real time.

## How It Works

### Producer (`producer.py`)
- Randomly generates simulated user activity events (page views, clicks, purchases)
- Serializes each event as JSON
- Publishes events to the `user-events` Kafka topic every 1–2 seconds

### Consumer (`consumer.py`)
- Subscribes to the `user-events` topic
- **Extracts** raw JSON messages
- **Transforms** events: normalizes event types, adds a processed timestamp, filters out low-value events
- **Loads** (prints/logs) the cleaned, enriched events to stdout

### Sample Event Flow

**Raw event (produced):**
```json
{"user_id": "u_4821", "event_type": "PURCHASE", "amount": 49.99, "timestamp": "2024-01-15T10:23:01"}
```

**Transformed event (consumed):**
```json
{"user_id": "u_4821", "event_type": "purchase", "amount": 49.99, "original_timestamp": "2024-01-15T10:23:01", "processed_at": "2024-01-15T10:23:01.842Z", "is_high_value": true}
```

## Configuration

Edit `config.py` to change:
- Kafka broker address
- Topic name
- Event generation rate
- High-value purchase threshold

## Example Output

```
[PRODUCER] Sent: {"user_id": "u_1042", "event_type": "CLICK", "amount": 0, "timestamp": "2024-01-15T10:23:00"}
[PRODUCER] Sent: {"user_id": "u_8731", "event_type": "PURCHASE", "amount": 120.50, "timestamp": "2024-01-15T10:23:01"}

[CONSUMER] Raw    : {"user_id": "u_1042", "event_type": "CLICK", ...}
[CONSUMER] Transformed: {"user_id": "u_1042", "event_type": "click", "is_high_value": false, "processed_at": "..."}
[CONSUMER] Filtered out low-value event for u_1042 (click)
[CONSUMER] Raw    : {"user_id": "u_8731", "event_type": "PURCHASE", ...}
[CONSUMER] Transformed: {"user_id": "u_8731", "event_type": "purchase", "is_high_value": true, "processed_at": "..."}
[CONSUMER] Loaded : user=u_8731 | type=purchase | amount=$120.50 | high_value=True
```