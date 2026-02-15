# Distributed Event Processing System

A production-grade, scalable event ingestion and real-time analytics service built in Go. This service accepts events via REST API, publishes them to Kafka, processes them asynchronously, and provides real-time analytics using Redis counters with durable storage in Postgres.

## Architecture

```
┌─────────┐      ┌──────────┐      ┌────────┐      ┌─────────┐
│ Client  │─────▶│   API   │─────▶│ Kafka  │─────▶│ Worker  │
└─────────┘      └──────────┘      └────────┘      └────┬────┘
                                                         │
                                                         ├───▶ Redis (Counters)
                                                         │
                                                         └───▶ Postgres (Durable Storage)
```

### Components

1. **API Server** (`cmd/api`): REST API that accepts events and publishes them to Kafka
2. **Worker** (`cmd/worker`): Kafka consumer that processes events, updates Redis counters, and persists to Postgres
3. **Kafka**: Message broker for event streaming
4. **Postgres**: Durable event storage
5. **Redis**: Low-latency counter storage for analytics

### Key Features

- **High Throughput**: Async event processing via Kafka
- **Real-time Analytics**: Redis-backed counters for instant analytics
- **Durability**: Postgres for persistent event storage
- **Idempotency**: Safe event processing with unique IDs
- **Graceful Shutdown**: Proper cleanup on termination
- **Structured Logging**: Production-ready logging with zap
- **Health Checks**: Health endpoint for monitoring
- **Rate Limiting**: Basic rate limiting middleware
- **Request Logging**: Middleware for request/response logging
- **Prometheus Metrics**: `http_requests_total`, `http_request_duration_seconds`, `events_ingested_total`, `events_processed_total`, etc.
- **Deep Health**: `/health` checks Redis (and optional Postgres) and returns 503 if dependencies are down
- **Retries**: Exponential backoff for Kafka publish and for worker Postgres/Redis calls

## Tech Stack

- **Language**: Go 1.21+
- **Web Framework**: chi router
- **Kafka Client**: segmentio/kafka-go
- **Database**: Postgres (pgx driver)
- **Cache**: Redis (go-redis)
- **Logging**: zap
- **Containerization**: Docker + Docker Compose

## Project Structure

```
.
├── cmd/
│   ├── api/          # API server entry point
│   └── worker/       # Kafka worker entry point
├── internal/
│   ├── cache/        # Redis cache layer
│   ├── config/       # Configuration management
│   ├── handlers/     # HTTP handlers
│   ├── kafka/        # Kafka producer/consumer
│   ├── metrics/      # Prometheus metrics
│   ├── middleware/   # HTTP middleware
│   ├── models/       # Data models
│   ├── pkg/retry/    # Retry with backoff
│   └── store/        # Postgres store layer
├── docker-compose.yml
├── Dockerfile
└── README.md
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Go 1.21+ (for local development)

### Running with Docker Compose

1. Clone the repository:
```bash
git clone <repository-url>
cd Distributed_Event_Processing_System
```

2. Start all services:
```bash
docker-compose up -d
```

This will start:
- Zookeeper (port 2181)
- Kafka (port 9092)
- Postgres (port 5432)
- Redis (port 6379)
- API Server (port 8080)
- Worker

3. Check service health:
```bash
curl http://localhost:8080/health
```

4. Stop all services:
```bash
docker-compose down
```

### Local Development

1. Start dependencies:
```bash
docker-compose up -d zookeeper kafka postgres redis
```

2. Set environment variables:
```bash
export POSTGRES_HOST=localhost
export POSTGRES_PORT=5432
export POSTGRES_USER=postgres
export POSTGRES_PASSWORD=postgres
export POSTGRES_DB=events_db
export REDIS_HOST=localhost
export REDIS_PORT=6379
export KAFKA_BROKERS=localhost:9092
export KAFKA_TOPIC=events
export KAFKA_GROUP_ID=event-processor
```

3. Run API server:
```bash
go run cmd/api/main.go
```

4. Run worker (in another terminal):
```bash
go run cmd/worker/main.go
```

## API Endpoints

### POST /event

Ingest a new event.

**Request:**
```bash
curl -X POST http://localhost:8080/event \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user123",
    "event_type": "click",
    "timestamp": 1699123456
  }'
```

**Response:** `202 Accepted`
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "accepted",
  "message": "event queued for processing"
}
```

### GET /analytics/global

Get global analytics across all users.

**Request:**
```bash
curl http://localhost:8080/analytics/global
```

**Response:** `200 OK`
```json
{
  "total_events": 1500,
  "event_type_counts": {
    "click": 800,
    "view": 500,
    "purchase": 200
  }
}
```

### GET /analytics/user/{user_id}

Get analytics for a specific user.

**Request:**
```bash
curl http://localhost:8080/analytics/user/user123
```

**Response:** `200 OK`
```json
{
  "user_id": "user123",
  "total_events": 45,
  "event_type_counts": {
    "click": 30,
    "view": 15
  }
}
```

### GET /health

Health check endpoint.

**Request:**
```bash
curl http://localhost:8080/health
```

**Response:** `200 OK` (or `503 Service Unavailable` if Redis is down)
```json
{
  "status": "healthy",
  "timestamp": 1699123456,
  "service": "event-processing-api",
  "checks": { "redis": "ok" }
}
```

### GET /metrics

Prometheus metrics (API server). Worker exposes metrics on port 8081.

```bash
curl http://localhost:8080/metrics
curl http://localhost:8081/metrics  # worker
```

## Configuration

Configuration is managed via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `SERVER_PORT` | `8080` | API server port |
| `SERVER_HOST` | `0.0.0.0` | API server host |
| `POSTGRES_HOST` | `localhost` | Postgres host |
| `POSTGRES_PORT` | `5432` | Postgres port |
| `POSTGRES_USER` | `postgres` | Postgres user |
| `POSTGRES_PASSWORD` | `postgres` | Postgres password |
| `POSTGRES_DB` | `events_db` | Postgres database |
| `POSTGRES_SSLMODE` | `disable` | Postgres SSL mode |
| `REDIS_HOST` | `localhost` | Redis host |
| `REDIS_PORT` | `6379` | Redis port |
| `REDIS_PASSWORD` | `` | Redis password |
| `REDIS_DB` | `0` | Redis database |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka broker addresses (comma-separated) |
| `KAFKA_TOPIC` | `events` | Kafka topic name |
| `KAFKA_GROUP_ID` | `event-processor` | Kafka consumer group ID |
| `METRICS_PORT` | `8081` | Worker metrics server port (empty = disabled) |

## Database Schema

The `events` table is automatically created on worker startup:

```sql
CREATE TABLE events (
    id UUID PRIMARY KEY,
    user_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    timestamp BIGINT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE(id)
);

CREATE INDEX idx_events_user_id ON events(user_id);
CREATE INDEX idx_events_event_type ON events(event_type);
CREATE INDEX idx_events_timestamp ON events(timestamp);
CREATE INDEX idx_events_created_at ON events(created_at);
```

## Redis Keys

The system uses the following Redis key patterns:

- `global:total` - Total event count globally
- `global:{event_type}` - Count per event type globally
- `user:{user_id}:total` - Total event count per user
- `user:{user_id}:{event_type}` - Count per event type per user

## Error Handling

- Events are validated before publishing to Kafka
- Failed Kafka publishes return 500 errors
- Worker continues processing even if individual events fail
- Database operations use transactions for batch inserts
- Redis failures are logged but don't stop processing

## Performance Considerations

- Kafka producer uses batching for better throughput
- Postgres connection pooling (5-25 connections)
- Redis connection pooling (5-10 connections)
- Idempotent event processing prevents duplicates
- Indexed database queries for fast lookups

## Monitoring

- **Health**: `GET /health` checks Redis (and optional Postgres); returns 503 if any dependency is down
- **Prometheus**: API exposes `GET /metrics`; worker exposes metrics on `METRICS_PORT` (default 8081). Metrics include `http_requests_total`, `http_request_duration_seconds`, `events_ingested_total`, `events_ingest_errors_total`, `events_processed_total`, `events_process_errors_total`
- Structured logging with request/response details and error context

## License

MIT
