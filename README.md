# FluxCore CDC

### Real-Time Heterogeneous Data Pipeline — PostgreSQL → Kafka → Elasticsearch

A production-grade, event-driven Change Data Capture (CDC) system that synchronizes a high-traffic relational database with a NoSQL search engine in sub-second latency. Built to demonstrate observable, resilient, log-based architecture principles used in modern FinTech and large-scale distributed systems.

---

## Architecture

<!-- Add architecture diagram here -->
![Architecture Diagram](docs/architecture.png)

```
┌──────────────┐    WAL Stream    ┌──────────────┐    Kafka Topics    ┌──────────────────┐
│  PostgreSQL  │ ──────────────►  │   Redpanda    │ ───────────────►  │  Elasticsearch   │
│  (Source DB) │                  │   (Broker)    │                   │  (Search Engine)  │
│  Port: 5433  │     Debezium    │  Port: 19092  │    Aiven Sink    │   Port: 9200      │
└──────────────┘    CDC Source    └──────────────┘    Connector       └──────────────────┘
       │                                │                                     │
       │                                │                                     │
       ▼                                ▼                                     ▼
  init.sql                      Redpanda Console                          Kibana
  (Schema)                      localhost:8080                        localhost:5601
```

---

## The Problem

In modern data-intensive applications, keeping multiple data stores in sync is one of the hardest distributed systems challenges. Traditional approaches like dual-writes, polling-based ETL, and application-level triggers introduce:

- **Data inconsistency** — race conditions between writes to different systems
- **High latency** — polling intervals create minutes-long delays
- **Tight coupling** — application code becomes entangled with sync logic
- **Performance overhead** — polling queries compete with production traffic

## The Solution

FluxCore CDC solves this using **log-based Change Data Capture**:

1. **Zero-impact capture** — reads PostgreSQL's Write-Ahead Log (WAL) directly, adding zero load to the production database
2. **Sub-second sync** — changes propagate in milliseconds, not minutes
3. **Guaranteed delivery** — Kafka's durable log ensures no event is lost, even during downstream failures
4. **Complete decoupling** — the source database has no knowledge of downstream consumers
5. **Full event history** — every INSERT, UPDATE, and DELETE is captured as an immutable event

---

## Tech Stack

| Component | Technology | Role |
|---|---|---|
| **Source Database** | PostgreSQL 15 | Transactional data store with logical replication enabled |
| **CDC Engine** | Debezium 2.4 | Reads PostgreSQL WAL and emits structured change events |
| **Message Broker** | Redpanda v23.2 | Kafka-compatible streaming platform (lighter, faster than Kafka) |
| **Sink Connector** | Aiven Elasticsearch Connector 7.0 | Consumes Kafka topics and writes to Elasticsearch |
| **Search Engine** | Elasticsearch 8.10 | Full-text search and analytics on synced data |
| **Visualization** | Kibana 8.10 | Dashboard for exploring Elasticsearch data |
| **Broker UI** | Redpanda Console v2.3 | Real-time Kafka topic inspection |
| **Monitoring** | Grafana | Pipeline metrics and alerting |
| **Data Simulator** | Python 3 + Faker | High-velocity FinTech transaction generator |
| **Orchestration** | Docker Compose | Multi-container deployment and networking |

---

## How Each Component Is Used

### PostgreSQL — The Source of Truth
Configured with `wal_level=logical` to enable logical replication. The WAL (Write-Ahead Log) is the internal transaction log that PostgreSQL writes to before applying changes to actual tables. Debezium reads this log directly — no triggers, no polling, no performance overhead.

### Debezium — The CDC Engine
Runs as a Kafka Connect source connector. It creates a **replication slot** (`fluxcore_slot`) on PostgreSQL and continuously streams WAL entries. Each database operation is converted into a structured JSON event containing:
- `"op": "c"` — CREATE (INSERT)
- `"op": "u"` — UPDATE
- `"op": "d"` — DELETE
- `before` / `after` states of the row

### Redpanda — The Message Broker
A Kafka-compatible streaming platform that acts as the durable transport layer. CDC events are published to topics named `fluxcore.public.users` and `fluxcore.public.ledger`. Redpanda provides:
- **Durability** — events persist even if Elasticsearch is temporarily down
- **Backpressure** — consumer lag is tracked, preventing data loss
- **Decoupling** — multiple consumers can independently read the same stream

### Aiven Elasticsearch Sink — The Bridge
Consumes events from Redpanda topics and writes them into Elasticsearch indices. The `ExtractNewRecordState` transform unwraps the Debezium envelope to extract only the final row state.

### Elasticsearch + Kibana — The Destination
Elasticsearch stores the synced data as searchable documents. Kibana provides a visual interface to explore, filter, and analyze the data in real-time.

---

## Data Model

### Users Table
```sql
CREATE TABLE users (
    user_id    VARCHAR(36) PRIMARY KEY,
    name       VARCHAR(100),
    email      VARCHAR(100) UNIQUE,
    risk_score DECIMAL(5,2),
    created_at TIMESTAMP DEFAULT NOW()
);
```

### Ledger Table (FinTech Transactions)
```sql
CREATE TABLE ledger (
    transaction_id VARCHAR(36) PRIMARY KEY,
    user_id        VARCHAR(36) REFERENCES users(user_id),
    amount         DECIMAL(12,2),
    currency       VARCHAR(3) DEFAULT 'USD',
    status         VARCHAR(20) DEFAULT 'PENDING',
    metadata       JSONB,
    created_at     TIMESTAMP DEFAULT NOW(),
    updated_at     TIMESTAMP DEFAULT NOW()
);
```

### Rich Metadata (JSONB)
Each transaction includes a JSONB metadata field containing:
```json
{
  "ip_address": "192.168.1.1",
  "device_id": "uuid",
  "merchant": "Acme Corp",
  "merchant_category": "RETAIL",
  "geo": { "lat": 40.7128, "lon": -74.0060 },
  "user_agent": "Mozilla/5.0..."
}
```

---

## Project Structure

```
FluxCore CDC/
├── docker-compose.yaml              # Full infrastructure stack (7 services)
├── requirements.txt                 # Python dependencies
├── README.md                        # This file
├── .gitignore                       # Git ignore rules
│
├── postgres/
│   └── init.sql                     # Database schema + logical replication setup
│
├── connect/
│   ├── Dockerfile                   # Debezium Connect image
│   ├── register-postgres.json       # CDC source connector config
│   ├── register-elasticsearch.json  # Elasticsearch sink connector config
│   └── plugins/                     # Host-mounted connector JARs
│       └── elasticsearch-connector-for-apache-kafka-7.0.0/
│
├── generator/
│   ├── generator.py                 # High-velocity FinTech data simulator
│   └── requirements.txt             # Generator-specific dependencies
│
└── docs/
    └── architecture.png             # Architecture diagram (add manually)
```

---

## Quick Start

### 1. Clone the Repository
```bash
git clone https://github.com/yourusername/FluxCore-CDC.git
cd FluxCore-CDC
```

### 2. Download the Elasticsearch Sink Connector
Download the Aiven Elasticsearch Connector and extract it into the plugins directory:
```bash
# Download from: https://github.com/Aiven-Open/elasticsearch-connector-for-apache-kafka/releases
# Extract to: connect/plugins/elasticsearch-connector-for-apache-kafka-7.0.0/
```

### 3. Set Up Python Environment
```bash
uv venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate   # Linux/Mac
uv pip install -r requirements.txt
```

### 4. Start the Infrastructure
```bash
docker-compose up -d
```
Wait ~30 seconds for all services to initialize (especially Kafka Connect).

### 5. Register the CDC Connectors
```bash
# Register the PostgreSQL source connector (Debezium)
curl -X POST -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @connect/register-postgres.json

# Register the Elasticsearch sink connector (Aiven)
curl -X POST -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @connect/register-elasticsearch.json
```

### 6. Verify Connectors Are Running
```bash
curl -s http://localhost:8083/connectors?expand=status
```
Both connectors should show `"state": "RUNNING"`.

### 7. Run the Data Simulator
```bash
python generator/generator.py
```
Press `Ctrl+C` to stop at any time. The CDC pipeline will continue to sync any partial data.

### 8. Explore the Data
| Service | URL | Purpose |
|---|---|---|
| **Kibana** | http://localhost:5601 | Browse synced data (Discover → Create data view → `fluxcore.*`) |
| **Redpanda Console** | http://localhost:8080 | Inspect Kafka topics and messages |
| **Elasticsearch** | http://localhost:9200 | Direct API access |
| **Grafana** | http://localhost:3000 | Monitoring dashboards (admin/admin) |

---

## Teardown & Restart

### Stop Everything and Delete All Data
```bash
docker-compose down -v
```
This removes all containers **and** their data volumes (~1.5 GB). Your source code and configs remain intact.

### Stop Without Deleting Data
```bash
docker-compose down
```
Data persists in Docker volumes. Next `docker-compose up -d` will restore state.

### Full Restart (Clean Slate)
```bash
# 1. Tear down everything
docker-compose down -v

# 2. Start fresh
docker-compose up -d

# 3. Wait ~30 seconds, then register connectors
curl -X POST -H "Content-Type:application/json" http://localhost:8083/connectors/ -d @connect/register-postgres.json
curl -X POST -H "Content-Type:application/json" http://localhost:8083/connectors/ -d @connect/register-elasticsearch.json

# 4. Run the generator
.venv\Scripts\activate
python generator/generator.py
```

---

## Proving CDC Works — The Manual Test

You can prove that **any** change to PostgreSQL is captured in real-time:

```bash
# Insert a record directly into Postgres
docker exec postgres psql -U cdc_user -d fluxcore -c \
  "INSERT INTO users (user_id, name, email, risk_score) VALUES ('manual-test', 'Manual Test', 'manual@test.com', 42.0);"

# Wait 2 seconds, then check Elasticsearch
curl -s "http://localhost:9200/fluxcore.public.users/_search?q=name:Manual"
```

The record appears in Elasticsearch within ~1-2 seconds — no application code needed.

---

## Key Design Decisions

### Why Redpanda Instead of Apache Kafka?
Redpanda is a Kafka-compatible streaming platform written in C++ (vs Kafka's Java/Scala). It provides:
- **Lower latency** — no JVM garbage collection pauses
- **Simpler operations** — single binary, no ZooKeeper dependency
- **Smaller footprint** — ideal for local development and resource-constrained environments
- **Full Kafka API compatibility** — works with all Kafka Connect connectors

### Why Host-Side Plugin Mounting?
The Aiven Elasticsearch connector is downloaded on the host and mounted into the Kafka Connect container via Docker volumes, instead of downloading it during the Docker build. This bypasses DNS/CDN resolution issues common in restricted network environments.

### Why Aiven Instead of Confluent Elasticsearch Connector?
The Confluent connector requires Confluent Hub authentication and is distributed under a proprietary license. The Aiven connector is fully open-source (Apache 2.0) and provides equivalent functionality.

### Why Logical Replication Over Triggers?
- **Triggers** add write amplification and lock contention to the source database
- **Polling** creates latency and wastes resources checking for changes
- **WAL-based CDC** reads the existing transaction log with zero overhead

---

## Performance

With the default configuration on a standard development machine:
- **Ingestion Rate**: ~1,000–1,200 transactions/second
- **CDC Latency**: < 2 seconds (Postgres → Elasticsearch)
- **Target Data Volume**: 5,000,000 records (~2.5–3 GB)
- **Batch Size**: 500 records per commit

---

## Troubleshooting

### Kafka Connect API (8083) Not Responding
The Connect service takes ~30 seconds to scan plugins and initialize. Check logs:
```bash
docker logs connect --tail 20
```
Look for: `Kafka Connect started`

### Connector Tasks Failed
```bash
curl -s http://localhost:8083/connectors/elasticsearch-sink/status
```
Common fix: delete and re-register the connector.

### Port 5432 Conflict
If you have a local PostgreSQL installation, it will conflict with the Docker container. The Docker Postgres is mapped to **port 5433** to avoid this.

### Generator Can't Connect to Postgres
Ensure the generator uses `host: 127.0.0.1` and `port: 5433` (not `localhost:5432`).

---

## License

This project is for educational and portfolio purposes.

---

## Author

**Abhay Tiwari**

Built to demonstrate expertise in distributed systems, event-driven architecture, and real-time data pipelines.
