# FastAPI × Kafka — Producer–Consumer

End‑to‑end demo of event‑driven messaging with **FastAPI** services producing to and consuming from **Apache Kafka**. It includes a Kafka/ZooKeeper stack via **Docker Compose**, a **Producer API** that validates input and publishes messages, and a **Consumer API** that polls the topic in the background.

> ✅ Built as a learning project to practice message queues, background workers, and service decoupling with Python.

---

## 📦 Tech Stack & Requirements

**Runtime / Language**
- Python 3.8+ (tested with CPython 3.8)

**Python libs**
- [fastapi](https://fastapi.tiangolo.com/)
- [kafka-python](https://github.com/dpkp/kafka-python) (`kafka` module, incl. `KafkaProducer`, `KafkaConsumer`, `KafkaAdminClient`)
- [pydantic](https://docs.pydantic.dev/) (request model validation)

**Infra**
- Docker & Docker Compose
- Apache Kafka (Confluent images) + ZooKeeper

**Local files**
```
kafka-consumer-producer/
├── docker-compose.yml
├── fastapi-producer/
│   ├── main.py
│   ├── kafka_producer.py
│   └── produce_schema.py
└── fastapi-consumer/
    └── main.py
```

> Note: The repo contains a `venv/` in the original snapshot, but for clean installs you should **create your own virtualenv** and install dependencies from `requirements.txt` (see below).

### Example `requirements.txt`

```
fastapi>=0.110,<1.0
uvicorn>=0.29
kafka-python>=2.0.2
pydantic>=2.0
```

---

## 🚀 Getting Started (End‑to‑End)

### 1) Start Kafka locally
From the project root:

```bash
docker compose up -d
# or: docker-compose up -d
```

This spins up:
- **ZooKeeper** on `22181 -> 2181`
- **Kafka Broker** on `9092` (and host listener `29092` in compose)
  
> Healthcheck waits until the broker is ready.

### 2) Create a Python env & install deps

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3) Run the Producer API

```bash
cd fastapi-producer
fastapi dev main.py --port 8001
```

The producer service:
- Ensures the topic exists at startup using `KafkaAdminClient` (`fastapi-topic` by default)
- Exposes a POST endpoint to publish a JSON message

Open docs: http://localhost:8000/docs

**Publish a message**
```bash
curl -X POST http://localhost:8000/produce \
  -H "Content-Type: application/json" \
  -d '{{"message":"hello from FastAPI"}}'
```

### 4) Run the Consumer API

```bash
cd ../fastapi-consumer
uvicorn fastapi dev main.py --port 8002
```

The consumer service:
- Sets up a `KafkaConsumer` subscribed to the same topic
- Starts polling in a background task when triggered

Open docs: http://localhost:8001/docs

**Start polling**
```bash
curl http://localhost:8001/trigger
```

**Stop polling**
```bash
curl http://localhost:8001/stop-trigger
```

> Tip: Watch your consumer terminal to see consumed event logs.

---

## 🧩 How It Works

**Flow overview**

```mermaid
sequenceDiagram
  autonumber
  participant Client
  participant ProducerAPI as FastAPI Producer
  participant Kafka as Kafka (Topic: fastapi-topic)
  participant ConsumerAPI as FastAPI Consumer

  Client->>ProducerAPI: POST /produce {{'message': '...'}}
  ProducerAPI->>Kafka: publish(message)
  Note right of Kafka: Message appended to topic partition
  ConsumerAPI->>Kafka: poll() in background task
  Kafka-->>ConsumerAPI: records batch
  ConsumerAPI-->>ConsumerAPI: process/log/ack (commit offset)
```

**Key pieces**
- **Schema & validation**: `ProduceMessage` (Pydantic) enforces non‑empty string with a length cap.
- **Producer**: `kafka_producer.py` creates a `KafkaProducer` with a JSON serializer and sends the payload to the topic, flushing on each send for demo clarity.
- **Admin bootstrap**: On app startup, a `KafkaAdminClient` ensures the topic (`fastapi-topic`) exists (idempotent).
- **Consumer**: `KafkaConsumer` runs in an asyncio background task; it deserializes JSON and logs/prints messages. A simple trigger endpoint starts/stops polling for clean demos.

---

## 💡 Why This Project

- To **learn event‑driven architecture basics** with Python.
- To practice **service decoupling**: API writes → queue → separate worker/reader.
- To understand **offsets, partitions, and backpressure** at a small scale.
- To try **FastAPI background tasks** next to a network client (Kafka).

---

## 🔭 Future Scope & Enhancements

**Reliability & scale**
- Use **partitions** & **consumer groups** for parallel consumption.
- Add **retries**, **DLQ** (dead letter topic), and **idempotency** keys.
- Adopt **exactly‑once** or **at‑least‑once** semantics where required.

**Data contracts**
- Switch to **Avro / Protobuf** schemas with a **Schema Registry**.
- Validate message schema evolution (compatibility checks).

**Async & performance**
- Migrate to **aiokafka** for async producers/consumers.
- Batch produce/consume with configurable `linger_ms`, `batch_size`, `fetch_max_bytes`.

**Observability**
- Expose **Prometheus metrics**, structured logs, and tracing (OTel).
- Add dashboards (Grafana) & alerts.

**Security & deployment**
- Configure **SASL/SSL** auth for Kafka.
- Containerize producer/consumer and add them to **docker‑compose**.
- Run on **MSK / Confluent Cloud** with secrets via env vars.

**Product ideas / real use‑cases**
- **Order pipeline** in e‑commerce (cart → order events → fulfillment).
- **Notifications** (abandoned cart offers, shipment updates).
- **Audit trails / activity streams**.
- **Streaming ETL** into warehouses (ClickHouse, BigQuery, etc.).
- **IoT/telemetry** ingestion at scale.

---

## 🎯 Purpose of Learning

- Practice **FastAPI** request handling & background tasks.
- Learn **Kafka** producer/consumer APIs & admin operations.
- Understand the lifecycle of **topics, partitions, and offsets**.
- Build intuition for **eventual consistency** & **loose coupling** in services.

---

## ⚙️ Configuration

Defaults are defined in code:

```
KAFKA_BROKER_URL = "localhost:9092"
KAFKA_TOPIC      = "fastapi-topic"
PRODUCER_CLIENT_ID = "fastapi_producer"
KAFKA_CONSUMER_ID  = "fastapi-consumer"
```

Override via environment variables or update the constants. If you publish Kafka on another interface (Docker, remote broker), update `KAFKA_ADVERTISED_LISTENERS` in `docker-compose.yml` and the app constants accordingly.


---

## 🤝 How to Contribute

1. **Fork** the repo and create a feature branch:
   ```bash
   git checkout -b feature/your-change
   ```
2. Set up the dev env as above and run both services.
3. Add tests or a small reproducible demo if changing logic.
4. Run linters/formatters (e.g., `ruff`, `black`) and ensure type hints where practical.
5. **Commit** with a clear message and **open a PR** describing the change, context, and screenshots/logs if relevant.

---

## 📚 Appendix

### Useful Kafka commands (inside broker container)

```bash
# List topics
docker exec -it broker kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic
docker exec -it broker kafka-topics --bootstrap-server localhost:9092 --describe --topic fastapi-topic

# Read from the beginning (debug)
docker exec -it broker kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic fastapi-topic --from-beginning
```

---

> _This is a minimal learning scaffold. Extend it, break it, and make it yours._ ✨
