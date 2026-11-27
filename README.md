
# GridFlow

**A Kafka-based data ingestion and integration engine for simulated smart meter data.**

GridFlow demonstrates a data engineering pipeline for ingesting electricity meter readings, validating and normalizing incoming data, processing batches, and storing readings in PostgreSQL. It supports Kafka-based JSON ingestion, XML file ingestion, idempotent database writes, dead-letter handling, REST APIs, and Prometheus metrics.

> Independent educational project using simulated meter data. GridFlow is not affiliated with any electricity utility or vendor.

---

## Architecture

```mermaid
flowchart TD
    SIM[Data Simulator] -->|JSON Events| K[Apache Kafka]
    K -->|meter.readings.json| W[GridFlow Worker]

    XML[XML Files] --> XI[XML Ingestion]
    XI --> DB[(PostgreSQL)]

    W -->|Validated & Normalized| DB
    W -->|Invalid Records| DLQ[Dead Letter Queue]

    DB --> API[Fastify REST API]
    W --> MET[Worker Metrics]
    API --> AM[API Metrics]

    MET --> PROM[Prometheus-compatible endpoints]
    AM --> PROM
```

## Features

- **Kafka ingestion:** Consumes simulated smart meter readings from Kafka.
- **XML ingestion:** Processes XML meter reading files through a dedicated ingestion workflow.
- **Data validation:** Validates incoming reading data before persistence.
- **Normalization:** Normalizes units, timestamps, and reading data.
- **Batch processing:** Processes records using configurable batch parameters.
- **Idempotent database writes:** Uses PostgreSQL conflict handling to prevent duplicate database records.
- **Late-data handling:** Tracks readings that fall outside the configured time window.
- **Dead-letter handling:** Handles invalid records through dead-letter mechanisms.
- **REST API:** Provides endpoints for querying readings, statistics, flows and health.
- **Monitoring:** Exposes Prometheus-compatible metrics.
- **Dockerized infrastructure:** Runs Kafka, PostgreSQL, API and Worker using Docker Compose.

## Technology Stack

| Component | Technology |
|---|---|
| Runtime | Node.js 22+ |
| Language | TypeScript |
| Message Broker | Apache Kafka 3.9 |
| Database | PostgreSQL 17 |
| API Framework | Fastify |
| XML Parser | fast-xml-parser |
| Validation | Zod |
| Metrics | prom-client |
| Configuration | YAML |
| Testing | Vitest |
| Linting | ESLint |
| Containerization | Docker & Docker Compose |

---

## Architecture Components

### 1. Data Simulator

The simulator generates synthetic electricity meter readings for different meters and reading types.

The generated readings are published to Kafka.

### 2. Kafka

Kafka acts as the messaging layer between the producer and the GridFlow Worker.

The JSON ingestion flow uses the topic:

`meter.readings.json`

### 3. GridFlow Worker

The worker consumes messages from Kafka and processes them through the configured ingestion pipeline.

The worker is responsible for processing, validation, normalization, database persistence and handling failed records.

### 4. PostgreSQL

PostgreSQL stores the normalized meter readings.

The database uses idempotent write behavior to prevent duplicate readings from being inserted repeatedly.

### 5. XML Ingestion

GridFlow supports ingestion from XML files through a dedicated ingestion command.

The XML ingestion workflow reads files from the configured inbox, maps XML fields into normalized reading records, validates records, and processes valid and invalid records appropriately.

### 6. REST API

The Fastify API provides endpoints for accessing stored readings, statistics, configured flows, health status and readiness.

### 7. Metrics

Prometheus-compatible metrics are exposed by the API and Worker processes.

Worker metrics include message consumption, records written, duplicates, database retries and in-flight batches.

---

## Project Structure

```text
GridFlow/
├── .github/
├── data/
│   ├── inbox/
│   ├── processed/
│   └── failed/
├── deploy/
│   └── docker-compose.yml
├── docs/
│   ├── benchmarks.md
│   ├── design.md
│   ├── runbook.md
│   └── testing.md
├── flows/
├── migrations/
├── scripts/
├── src/
│   ├── api/
│   ├── config/
│   ├── db/
│   ├── dlq/
│   ├── metrics/
│   ├── simulator/
│   ├── sources/
│   ├── stages/
│   └── worker/
├── test/
│   └── unit/
├── Dockerfile
├── package.json
├── tsconfig.json
└── README.md
```

---

## Getting Started

### Prerequisites

- Node.js 22+
- npm
- Docker
- Docker Compose

### 1. Clone the repository

```bash
git clone https://github.com/NileshKumar906/GridFlow
cd gridflow
```

### 2. Install dependencies

```bash
npm install
```

### 3. Start the infrastructure

From the project root:

```powershell
docker compose -p gridflow -f deploy/docker-compose.yml up --build -d
```

This starts:

| Service | Port |
|---|---:|
| Kafka | 9092 |
| PostgreSQL | 5433 |
| API | 3001 |
| Worker Metrics | 3002 |

### 4. Check running containers

```powershell
docker compose -p gridflow -f deploy/docker-compose.yml ps
```

### 5. Verify API health

```powershell
curl.exe http://localhost:3001/health
```

Expected response:

```json
{"status":"ok"}
```

Check readiness:

```powershell
curl.exe http://localhost:3001/ready
```

Expected response:

```json
{"status":"ready"}
```

---

## Data Ingestion

### Kafka JSON ingestion

GridFlow uses Kafka for simulated meter reading ingestion.

The simulator can be launched using the simulator profile.

Example:

```powershell
docker compose -p gridflow -f deploy/docker-compose.yml --profile simulator run --rm simulator node dist/src/simulator/cli.js --count 12 --rate 10 --meters 100 --dirtyRatio 0 --duplicateRatio 0 --lateRatio 0 --seed 777
```

This command generates a controlled batch of simulated readings.

The Worker consumes the messages and writes valid records to PostgreSQL.

### XML ingestion

XML ingestion is supported through a dedicated Docker Compose profile.

Run:

```powershell
docker compose -p gridflow -f deploy/docker-compose.yml --profile xml run --rm xml-ingest
```

The XML ingestion workflow supports:

- Reading XML files from the inbox.
- Mapping XML fields into meter reading records.
- Validation and normalization.
- Processing valid readings.
- Handling invalid records.
- Duplicate-aware persistence.

The XML data directory is mounted into the ingestion container.

---

## API Reference

The API is available at:

`http://localhost:3001`

### Health

| Endpoint | Description |
|---|---|
| `GET /health` | API liveness check |
| `GET /ready` | Database readiness check |

### Readings

| Endpoint | Description |
|---|---|
| `GET /readings` | Query readings with filters and pagination |
| `GET /readings/latest` | Retrieve the latest reading |
| `GET /readings/hourly` | Retrieve hourly aggregates |

### System

| Endpoint | Description |
|---|---|
| `GET /flows` | View configured data flows |
| `GET /stats` | View database statistics |
| `GET /metrics` | API Prometheus metrics |

### Example requests

#### Latest reading

```powershell
curl.exe http://localhost:3001/readings/latest
```

#### Latest five readings

```powershell
curl.exe "http://localhost:3001/readings?limit=5"
```

#### Filter by meter

```powershell
curl.exe "http://localhost:3001/readings?meterId=MTR-000086&limit=10"
```

#### Filter by reading type

```powershell
curl.exe "http://localhost:3001/readings?readingType=current&limit=10"
```

#### Statistics

```powershell
curl.exe http://localhost:3001/stats
```

#### Flow configuration

```powershell
curl.exe http://localhost:3001/flows
```

#### API metrics

```powershell
curl.exe http://localhost:3001/metrics
```

#### Worker metrics

```powershell
curl.exe http://localhost:3002/metrics
```

---

## Monitoring

GridFlow exposes Prometheus-compatible metrics.

### Worker metrics

Worker metrics are available at:

`http://localhost:3002/metrics`

Metrics include:

| Metric | Description |
|---|---|
| `gridflow_messages_consumed_total` | Messages consumed by the worker |
| `gridflow_records_written_total` | Records inserted into the database |
| `gridflow_duplicates_total` | Duplicate records skipped |
| `gridflow_dead_letters_total` | Dead-lettered records |
| `gridflow_batch_duration_seconds` | Batch processing duration histogram |
| `gridflow_db_retries_total` | Database retries |
| `gridflow_inflight_batches` | Currently in-flight batches |

### API metrics

API metrics are available at:

`http://localhost:3001/metrics`

The metrics endpoints are Prometheus-compatible and can be used as the basis for monitoring integrations.

---

## Database Idempotency

GridFlow uses PostgreSQL idempotent write behavior.

Repeated deliveries of the same reading are handled using database conflict handling, helping prevent duplicate records from being persisted.

The intended processing model combines Kafka delivery with idempotent database writes.

> Idempotent persistence does not mean exactly-once delivery across Kafka and PostgreSQL. GridFlow does not claim distributed exactly-once transactions.

---

## Testing and Code Quality

Run unit tests:

```powershell
npm run test
```

Run lint:

```powershell
npm run lint
```

Run TypeScript type checking:

```powershell
npm run typecheck
```

Build:

```powershell
npm run build
```

### Verified checks

The following checks have been successfully performed during project verification:

- Unit tests passed.
- ESLint passed.
- TypeScript type checking passed.
- Docker services were running.
- Kafka and PostgreSQL reported healthy.
- API health and readiness endpoints were verified.
- Readings API returned persisted data.
- Worker metrics confirmed a controlled test batch of 12 messages consumed and 12 records written.

Verification reflects the tested environment and execution runs; it is not a production reliability certification.

---

## Configuration

The project uses environment-based configuration.

Example configuration:

```env
DATABASE_URL=postgres://gridflow:gridflow@localhost:5432/gridflow
KAFKA_BROKERS=localhost:9092
KAFKA_GROUP_ID=gridflow-worker
FLOWS_DIR=flows
INBOX_DIR=data/inbox
LATE_WINDOW_HOURS=24
BATCH_SIZE=500
BATCH_MAX_WAIT_MS=200
DB_RETRIES=5
XML_LARGE_FILE_BYTES=5242880
```

Docker Compose uses container-specific service addresses for Kafka and PostgreSQL.

---

## Limitations

GridFlow is an independent educational project, not a production utility integration platform.

Current limitations include:

- Simulated meter data rather than real utility data.
- No authentication or authorization layer.
- No production-grade deployment guarantees.
- No distributed exactly-once transaction between Kafka and PostgreSQL.
- No production benchmark results.
- No frontend dashboard.
- No real utility protocol integrations.
- No schema registry integration.
- Production-scale throughput and resilience have not been established.

---

## Future Improvements

Potential improvements include:

- Dashboard for ingestion and meter monitoring.
- More comprehensive integration tests.
- Failure injection and recovery tests.
- Graceful shutdown and backpressure testing.
- Benchmarking under controlled workloads.
- Improved latency metrics instrumentation.
- Deployment automation.
- Authentication and authorization.
- Additional ingestion formats and protocols.

---

## License

This project is intended for educational and demonstration purposes.

Add an explicit open-source license before allowing reuse under formal licensing terms.
