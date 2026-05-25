# NexusPlatform — Architecture Deep Dive

> Cloud-Native Distributed Commerce Platform · Designed for 1M+ orders/day · 99.9% SLO

---

## Table of Contents

1. [System Overview](#1-system-overview)
2. [Service Architecture](#2-service-architecture)
3. [Distributed Patterns](#3-distributed-patterns)
4. [Data Architecture](#4-data-architecture)
5. [Event Streaming](#5-event-streaming)
6. [Observability](#6-observability)
7. [Infrastructure & Deployment](#7-infrastructure--deployment)
8. [Security](#8-security)
9. [Architecture Decision Records (ADRs)](#9-architecture-decision-records)
10. [SLOs & Error Budgets](#10-slos--error-budgets)

---

## 1. System Overview

```
                          ┌─────────────────────────────────────────┐
                          │          CLIENTS / CDN / WAF             │
                          └──────────────────┬──────────────────────┘
                                             │ HTTPS
                          ┌──────────────────▼──────────────────────┐
                          │           Istio Ingress Gateway          │
                          │         (TLS termination, mTLS)          │
                          └──────────────────┬──────────────────────┘
                                             │
                          ┌──────────────────▼──────────────────────┐
                          │              API Gateway                 │
                          │  JWT Auth · Rate Limit · Circuit Breaker │
                          │  Distributed Tracing · Load Balancing    │
                          └──┬──────────┬───────────┬───────────────┘
                             │          │           │
              ┌──────────────▼──┐  ┌────▼────┐  ┌──▼──────────────┐
              │  Order Service  │  │Inventory│  │ Payment Service  │
              │  CQRS+EventSrc  │  │ Service │  │ Idempotency Key  │
              │  Saga Orchestr. │  │Redlock  │  │ Exactly-once     │
              └──────┬──────────┘  └────┬────┘  └──┬──────────────┘
                     │                  │           │
              ┌──────▼──────────────────▼───────────▼──────────────┐
              │                   Apache Kafka                       │
              │  nexus.orders (12p) · nexus.payments (12p)          │
              │  nexus.notifications (6p) · nexus.orders.dlq (3p)   │
              └──────────────────────┬──────────────────────────────┘
                                     │
                          ┌──────────▼──────────────┐
                          │   Notification Service   │
                          │  TypeScript · SMTP/SES   │
                          │  Dead Letter Queue retry  │
                          └─────────────────────────┘

  Data Stores (one per service — no shared databases):
  ┌──────────────────┐  ┌─────────────────┐  ┌─────────────────┐
  │ PostgreSQL        │  │  PostgreSQL      │  │  PostgreSQL      │
  │ orders DB         │  │  inventory DB    │  │  payments DB     │
  │ Event Store table │  │  + Redis Cluster │  │  idempotency tbl │
  └──────────────────┘  └─────────────────┘  └─────────────────┘

  Observability:
  ┌───────────┐  ┌─────────────┐  ┌──────────────────────┐
  │ Prometheus│  │   Jaeger    │  │  Grafana Dashboards   │
  │ + Alertmgr│  │ Distributed │  │  SLO / Error Budget   │
  └───────────┘  │  Tracing    │  └──────────────────────┘
                 └─────────────┘
```

---

## 2. Service Architecture

### 2.1 API Gateway
**Responsibility:** The single public entry point. Handles cross-cutting concerns so downstream services stay lean.

| Concern | Implementation |
|---------|---------------|
| Authentication | RS256 JWT validation — stateless, supports key rotation |
| Rate Limiting | **Sliding window** algorithm via Redis sorted sets — atomic Lua script |
| Circuit Breaker | Per-upstream state machine (CLOSED → OPEN → HALF-OPEN) |
| Load Balancing | Round-robin across service replicas with health-aware routing |
| Distributed Tracing | OpenTelemetry trace propagation (W3C TraceContext headers) |

**Rate Limiter — Redis Lua Script (atomic sliding window):**
```lua
local key    = KEYS[1]
local now    = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit  = tonumber(ARGV[3])
local req_id = ARGV[4]

-- Remove expired entries
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window * 1000)
local count = redis.call('ZCARD', key)
if count >= limit then
  return 0   -- reject
end
redis.call('ZADD', key, now, req_id)
redis.call('PEXPIRE', key, window * 1000)
return 1     -- allow
```

### 2.2 Order Service — CQRS + Event Sourcing + Saga
**The most complex service** — demonstrates multiple advanced distributed patterns simultaneously.

**CQRS (Command Query Responsibility Segregation):**
```
Write path:  HTTP → Command Handler → Domain Aggregate → Event Store (PostgreSQL)
                                                       → Kafka Producer
Read path:   HTTP → Query Handler  → Read Model (PostgreSQL materialized view)
```

Commands: `PlaceOrder`, `CancelOrder`, `UpdateOrderStatus`
Queries:  `GetOrder`, `ListOrders`, `GetOrderHistory`

**Event Sourcing:**
Every state change is stored as an immutable event. The current state is derived by replaying events.

```
EventStore table:
┌──────────────────────────────────────────────────┐
│ aggregate_id │ sequence │ event_type │ payload    │
│ order-123    │ 1        │ ORDER_PLACED │ {...}    │
│ order-123    │ 2        │ STOCK_RESERVED │ {...}  │
│ order-123    │ 3        │ PAYMENT_DONE │ {...}    │
│ order-123    │ 4        │ ORDER_CONFIRMED │ {...} │
└──────────────────────────────────────────────────┘

Snapshot every 100 events → O(1) rehydration for long-lived orders
```

**Saga Orchestrator — Distributed Transaction Management:**
```
PlaceOrder Saga State Machine:

  ┌────────────┐  RESERVE     ┌──────────────────┐  CHARGE     ┌───────────────────┐
  │  PENDING   │─────────────►│ STOCK_RESERVED   │────────────►│ PAYMENT_PROCESSING│
  └────────────┘              └──────────────────┘             └────────┬──────────┘
                                      │                                  │
                               RESERVE_FAILED                    PAYMENT_CONFIRMED
                                      │                                  │
                                      ▼                                  ▼
                              ┌───────────────┐               ┌─────────────────┐
                              │    FAILED     │               │   CONFIRMED     │
                              └───────────────┘               └─────────────────┘
                                                                        │
                                                               PAYMENT_FAILED
                                                                        │
                                                                        ▼
                                                     ┌──────────────────────────────┐
                                                     │ COMPENSATING: Release Stock  │
                                                     └──────────────────────────────┘
```

### 2.3 Inventory Service — Distributed Locking
**Challenge:** Prevent overselling when multiple order service instances process concurrent orders for the same SKU.

**Solution: Redlock Algorithm (Martin Kleppmann)**
```
Try to acquire lock on N Redis nodes (N=3 in production):

  Node 1: SET lock:SKU-123 token NX PX 5000  → OK
  Node 2: SET lock:SKU-123 token NX PX 5000  → OK
  Node 3: SET lock:SKU-123 token NX PX 5000  → FAIL (network partition)

  Acquired: 2/3 nodes = majority ✓
  Validity = TTL - (elapsed_time + clock_drift_factor)

  Critical section: check and decrement stock atomically
  Release: Lua script — only release if token matches (prevent thundering herd)
```

### 2.4 Payment Service — Idempotency
**Challenge:** Networks are unreliable. Clients retry. We must process each payment exactly once.

**Solution: Idempotency Keys**
```
1. Client generates idempotency_key (UUID) before the first request
2. Server checks: SELECT * FROM idempotency_keys WHERE key = $1
3. If found and status = COMPLETED → return cached response (no re-processing)
4. If found and status = IN_FLIGHT → return 409 Conflict
5. If not found → process payment, store result atomically
```

---

## 3. Distributed Patterns

### 3.1 Saga Pattern (vs 2-Phase Commit)
We deliberately chose Saga over 2PC because:
- 2PC blocks resources across services — unacceptable at our scale
- Saga uses compensating transactions for rollback
- Each step is independent and retryable
- Failure isolation: one service failure doesn't block others

### 3.2 Circuit Breaker State Machine
```
Requests succeed normally
       │
  CLOSED ──────► OPEN (after 5 consecutive failures)
    ▲                │
    │                ▼ (after 30s timeout)
    └──── HALF-OPEN (allow 1 probe request)
              │
         Success: back to CLOSED
         Failure: back to OPEN
```

### 3.3 Bulkhead Isolation
Each service has its own connection pool and goroutine limits. A spike in one service cannot exhaust resources for others.

### 3.4 Outbox Pattern
Order Service writes to both the `orders` table and `outbox` table in the **same local transaction**. A separate goroutine publishes outbox events to Kafka. This prevents the dual-write problem (lost events on crash between DB write and Kafka produce).

---

## 4. Data Architecture

### 4.1 Database per Service
Each service owns its data exclusively. No shared databases. Services communicate via API or events only.

| Service | Database | Why |
|---------|----------|-----|
| order-service | PostgreSQL (event store + read model) | ACID transactions for event sourcing |
| inventory-service | PostgreSQL + Redis | Redis for distributed locks; PG for durable state |
| payment-service | PostgreSQL | Idempotency keys require ACID |
| notification-service | Stateless | State lives in Kafka consumer offsets |

### 4.2 Read Replicas
Order and inventory services connect to read replicas for query handlers, reducing load on primary databases.

---

## 5. Event Streaming

### 5.1 Topic Design
```
nexus.orders          — 12 partitions — key: order_id (consistent routing)
nexus.payments        — 12 partitions — key: order_id
nexus.notifications   — 6 partitions  — key: user_id
nexus.orders.dlq      — 3 partitions  — Dead Letter Queue for failed events
```

**Partition count rationale:** 12 partitions = 12 parallel consumers per group. Sized for 3x current throughput headroom.

### 5.2 At-Least-Once vs Exactly-Once
- **Kafka consumers:** at-least-once (commit after processing)
- **Payment processing:** exactly-once via idempotency keys
- **Inventory updates:** exactly-once via database unique constraints on `(order_id, event_type)`

### 5.3 Dead Letter Queue
Failed messages (after 3 retries with exponential backoff) are sent to `nexus.orders.dlq`. A separate alerting job monitors DLQ depth and pages on-call if > 100 messages.

---

## 6. Observability

### 6.1 The Three Pillars

**Metrics (Prometheus)**
- `http_requests_total{service,status,method}` — RED (Rate, Errors, Duration)
- `http_request_duration_seconds_bucket` — latency histograms
- `inventory_reservation_total` / `_failed_total` — business metrics
- `redlock_acquisition_failed_total` — infrastructure health
- `kafka_consumer_lag` — stream processing health

**Distributed Tracing (Jaeger / OpenTelemetry)**
- Every request carries a TraceID from entry at API Gateway
- All downstream calls, Kafka messages, and DB queries are children spans
- Trace sampling: 100% for errors, 1% for successes (head-based sampling)

**Structured Logging (Zap)**
```json
{
  "level": "info",
  "ts": "2025-05-25T10:23:44Z",
  "service": "order-service",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "order_id": "ord_01HZ...",
  "event": "saga_step_completed",
  "step": "STOCK_RESERVED",
  "duration_ms": 12
}
```

### 6.2 SLO Alerting
Alerts fire before users notice:
- **Error rate > 0.1%** for 2 minutes → PagerDuty page
- **p99 latency > 500ms** for 5 minutes → Slack warning
- **Kafka consumer lag > 10,000** → Critical page
- **HPA at max replicas** → Scale-up warning

---

## 7. Infrastructure & Deployment

### 7.1 Kubernetes Architecture
```
nexus namespace (Istio mTLS enforced):
  api-gateway        → HPA: 3–20 pods, custom metric: http_requests_per_second
  order-service      → HPA: 2–10 pods, CPU 70%
  inventory-service  → HPA: 2–10 pods, CPU 70%
  payment-service    → HPA: 2–8 pods,  CPU 70%
  notification-svc   → HPA: 1–5 pods,  Kafka lag metric
```

**PodDisruptionBudget:** Guarantees `minAvailable: 2` during node drains — no downtime during cluster upgrades.

**TopologySpreadConstraints:** Pods distributed evenly across availability zones — single AZ failure doesn't take down a service.

### 7.2 Progressive Delivery (Canary)
```
Deploy step 1:  10% traffic → canary version
                5 min observation (error rate < 1%)
Deploy step 2:  50% traffic
Deploy step 3: 100% traffic (canary becomes stable)
Rollback:       Instant via Istio weight change (0ms downtime)
```

### 7.3 AWS Infrastructure (Terraform)
```
VPC (multi-AZ: us-east-1a, 1b, 1c)
  ├── EKS Cluster (Kubernetes 1.29)
  │     ├── System node group  (t3.medium × 3)
  │     └── App node group     (m5.xlarge, 3–20 nodes, Spot + On-demand mix)
  ├── Amazon MSK (Kafka 3.6, 3 brokers, m5.xlarge)
  ├── Amazon RDS PostgreSQL 16 (Multi-AZ, gp3 storage, read replicas)
  ├── Amazon ElastiCache Redis 7 (cluster mode, 3 shards × 1 replica)
  └── Application Load Balancer → Istio Ingress Gateway
```

---

## 8. Security

| Layer | Control |
|-------|---------|
| Network | Istio mTLS — all service-to-service traffic encrypted |
| Authentication | RS256 JWT — stateless, short-lived (15min), refresh tokens (7d) |
| Authorisation | RBAC enforced per route in API Gateway |
| Secrets | AWS Secrets Manager → Kubernetes ExternalSecrets operator |
| Container | Non-root user (65534), read-only filesystem, no privilege escalation |
| Images | Trivy vulnerability scan on every CI build (blocks CRITICAL/HIGH) |
| Kubernetes | Pod Security Standards: `restricted` profile on nexus namespace |

---

## 9. Architecture Decision Records

### ADR-001: Saga over 2-Phase Commit
**Status:** Accepted  
**Context:** Distributed transactions across 3 services (Order, Inventory, Payment).  
**Decision:** Saga Orchestrator pattern. Order Service coordinates the saga and sends compensating commands on failure.  
**Consequences:** Eventual consistency (not immediate). Business logic is explicit in the saga. Each step is idempotent.

### ADR-002: Event Sourcing for Order Service
**Status:** Accepted  
**Context:** Orders need full audit trail, temporal queries ("what was this order's state at 2pm?"), and replay capability.  
**Decision:** Store events in PostgreSQL event store. Derive state by replaying events. Snapshot every 100 events.  
**Consequences:** More complex rehydration. Enables full audit, debugging, and new read projections without schema migrations.

### ADR-003: Go for Backend Services
**Status:** Accepted  
**Context:** Services need to handle 10K+ concurrent connections efficiently.  
**Decision:** Go — goroutines, built-in concurrency, sub-millisecond GC pauses, single binary deployments.  
**Consequences:** Team needs Go expertise. Smaller binary sizes. Better performance per CPU core vs JVM.

### ADR-004: Kafka over RabbitMQ
**Status:** Accepted  
**Context:** Need durable, replayable event stream with partition-based ordering.  
**Decision:** Apache Kafka (AWS MSK). Retained events for 7 days. Consumer groups for horizontal scaling.  
**Consequences:** Higher operational complexity. Enables event replay, new consumers without re-sending events, stream processing.

### ADR-005: Database per Service (No Shared DB)
**Status:** Accepted  
**Context:** Monolith had a shared PostgreSQL database creating tight coupling and deployment dependencies.  
**Decision:** Each service owns its schema. Cross-service data access only via API or events.  
**Consequences:** Data duplication for some read models. No cross-service JOINs. Independent deployments and scaling.

---

## 10. SLOs & Error Budgets

| SLO | Target | Measurement |
|-----|--------|-------------|
| Order placement success rate | 99.9% | `1 - (5xx / total)` over 30d rolling |
| API Gateway p99 latency | < 200ms | `histogram_quantile(0.99, ...)` |
| Order service p99 latency | < 500ms | `histogram_quantile(0.99, ...)` |
| Notification delivery lag | < 60s | Kafka consumer lag metric |
| Deployment success rate | 99% | Successful rollouts / total rollouts |

**Error Budget:** 0.1% error rate allowance = 43.8 minutes of downtime per 30 days.  
If error budget is < 10% remaining → freeze non-critical feature deployments until budget resets.
