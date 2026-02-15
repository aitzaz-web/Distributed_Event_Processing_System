# Level-Up Roadmap

Prioritized ideas to take this from "production-ready demo" to "senior-level portfolio piece."

**Done:** Tier 1 (Prometheus metrics, deep health checks, retry with backoff) is implemented.

---

## Tier 1: Observability & Reliability (Do First) ✅

| Item | Why | Effort |
|------|-----|--------|
| **Prometheus metrics** | Standard for production; request counts, latencies, Kafka lag, errors | Small |
| **Deep health checks** | `/health` should probe Postgres, Redis, Kafka; readiness vs liveness | Small |
| **Retry with backoff** | Kafka publish and Redis/DB in worker; exponential backoff, max retries | Small |
| **Structured error responses** | JSON error body with code, message, request_id for clients | Small |

---

## Tier 2: Testing & Quality

| Item | Why | Effort |
|------|-----|--------|
| **Unit tests** | Handlers, store, cache, validation logic; high coverage on critical paths | Medium |
| **Integration tests** | API + testcontainers (Postgres, Redis, Kafka) or Docker Compose | Medium |
| **CI pipeline** | GitHub Actions: build, test, lint (golangci-lint), optional Docker build | Small |

---

## Tier 3: Features & API

| Item | Why | Effort |
|------|-----|--------|
| **Bulk event ingestion** | `POST /events` with array; fewer round-trips, better throughput | Small |
| **Time-windowed analytics** | e.g. `?since=24h` for global/user analytics | Medium |
| **Event history API** | `GET /events?user_id=&limit=&cursor=` from Postgres (paginated) | Medium |
| **OpenAPI/Swagger** | Documented API; client generation, contract testing | Small–Medium |

---

## Tier 4: Resilience & Scale

| Item | Why | Effort |
|------|-----|--------|
| **Dead letter queue (DLQ)** | Failed events → DLQ topic or table; replay/investigation | Medium |
| **Circuit breaker** | For Redis/Postgres in worker to avoid cascading failures | Medium |
| **Configurable timeouts** | Per-request and global timeouts for DB, Redis, Kafka | Small |
| **Kubernetes manifests** | Deployments, Services, HPA, configmaps for k8s | Medium |

---

## Tier 5: Security & Polish

| Item | Why | Effort |
|------|-----|--------|
| **API key or JWT auth** | Protect ingestion and/or analytics in real deployments | Medium |
| **Rate limit by API key** | Per-tenant or per-key limits | Small (if auth exists) |
| **Input limits** | Max body size, max event_type length, allowlist for event types | Small |
| **CORS configuration** | Explicit allowed origins for web clients | Small |

---

## Suggested Order

1. **Prometheus metrics** + **deep health** + **retries** → observability and resilience in one pass.  
2. **Unit tests** + **CI** → quality gate and confidence for future changes.  
3. **Bulk ingestion** + **time-windowed analytics** → clear feature wins for interviews.

If you say which tier (or specific items) you want to focus on, we can implement them next (e.g. metrics + health + retries, or tests + CI).
