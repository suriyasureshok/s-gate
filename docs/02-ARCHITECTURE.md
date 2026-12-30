# S-Gate: System Architecture & Infrastructure Specification

| Field | Value |
|---|---|
| **Document ID** | `SGATE-ARCH-002` |
| **Version** | `1.0.0` |
| **Related Docs** | [01-PRD.md](./01-PRD.md) · [03-DATABASE_SCHEMA.md](./03-DATABASE_SCHEMA.md) · [05-WORKER_AND_RESILIENCE.md](./05-WORKER_AND_RESILIENCE.md) |

---

## 1. Architectural Principles & Runtime Lanes

S-Gate separates **deterministic money movement** from **probabilistic AI incident intelligence**, operating across four isolated execution lanes:

| Lane | Execution Mode | Primary Components | Key Behavior & Guardrails |
|---|---|---|---|
| **Edge / Upstream** | External HTTP | Mobile App / Merchant Portal → `POST /v1/settle` | Sends `Idempotency-Key` header. Exposes `GET /docs` and `GET /v1/ops/dashboard`. |
| **Hot Path (Money Movement)** | Synchronous, deterministic | `app/main.py` (FastAPI) ↔ Redis 7 + PostgreSQL 16 | Redis fast-gate (`idem:{key}`, `<2ms`, 24h TTL). On miss: `PROCESSING` conflict guard (`409 Conflict`), alphabetical row locks (`ORDER BY account_id FOR UPDATE`), `NUMERIC(12,2)` updates, atomic `transactions` (`ACCEPTED`) + `outbox_events` (`PENDING`) commit. |
| **Settlement Path (Partner Sync)** | Asynchronous, self-healing | `app/worker.py` ↔ PostgreSQL 16 + Redis 7 → Partner Bank API | Polls every `500ms` (limit `10`) using `FOR UPDATE SKIP LOCKED`, immediately marks rows `IN_PROGRESS` to release DB locks before HTTP calls, respects `circuit:partner_bank` (`OPEN` `30s` after `5` failures), `httpx` `3.0s` timeout, backoff + jitter, `DEAD_LETTER` at `3` retries. |
| **Intelligence Path (AIOps)** | Post-failure, isolated | `app/core_utils.py` (`mask_pii`) + Gemini (`MOCK_MODE` fallback) | Runs outside transaction path via `POST /v1/ops/triage-dlq`, `GET /v1/ops/incident-brief`, and `POST /v1/ops/resolve-dlq/{event_id}`. Redacts PII before LLM inference and writes structured JSON to `ai_triage_summary`. |

> **Future Optimization Seam:** `app/core_utils.py` isolates pure CPU-bound logic (`mask_pii()`) with zero database or framework imports so it can later be swapped for a Rust/PyO3 native module without touching `main.py` or `worker.py`.

---

## 2. Local Docker Runtime Architecture

```mermaid
flowchart TB
    subgraph Edge["Upstream Edge"]
        Client["Upstream Payment Initiator<br/>(Mobile App / Merchant Portal)"]
    end

    subgraph HotPath["Hot Path — Synchronous & Deterministic"]
        API["API Service (FastAPI)<br/>app/main.py · Python 3.12 · :8000"]
        Redis[("Redis 7<br/>Fast-Gate & Circuit State · :6379<br/>idem:{key} (24h TTL)<br/>circuit:partner_bank (30s TTL)")]
        PG[("PostgreSQL 16 — ACID Ledger<br/>init.sql · :5432<br/>accounts · transactions · outbox_events<br/>Partial Indexes: PENDING / DLQ / PROCESSING / FAILED")]
    end

    subgraph SettlementPath["Settlement Path — Async & Self-Healing"]
        Worker["Background Worker<br/>app/worker.py · stop_grace_period: 15s<br/>SIGTERM / SIGINT Graceful Drain"]
        Partner["Downstream Partner Bank API<br/>PARTNER_BANK_URL<br/>(/mock-partner-bank simulator)"]
    end

    subgraph AIOps["Intelligence Path — Post-Failure AIOps"]
        PII["PII Redaction Layer<br/>app/core_utils.py · mask_pii()<br/>(Pure Python · Rust/PyO3 Seam)"]
        LLM["Gemini AI Ops / MOCK_MODE<br/>google-genai · Structured JSON"]
    end

    subgraph Verification["Verification & Tooling"]
        Chaos["Chaos Test & Demo Scripts<br/>tests/chaos_test.py · demo.sh"]
    end

    Client -->|"POST /v1/settle<br/>Idempotency-Key"| API
    API -->|"1. Check / SETEX idem:{key} (<2ms)"| Redis
    API -->|"2. Atomic ACID Tx (A-Z Row Lock,<br/>Ledger, PROCESSING/ACCEPTED, Outbox PENDING)"| PG

    Worker -->|"Check circuit:partner_bank /<br/>Incr fail counter"| Redis
    Worker -->|"Poll 500ms (SKIP LOCKED -> IN_PROGRESS,<br/>ORDER BY next_retry_at, created_at)"| PG
    Worker -->|"HTTP POST (httpx timeout 3.0s,<br/>backoff + jitter)"| Partner

    PG -->|"Fetch DEAD_LETTER (summary IS NULL)<br/>+ last_error + trace_id logs"| PII
    PII -->|"Scrubbed payload<br/>(ACCT_****1234, [REDACTED])"| LLM
    LLM -->|"Persist ai_triage_summary JSONB"| PG
    Redis -.->|"Error metrics for<br/>GET /v1/ops/incident-brief"| LLM

    Chaos -.->|"50–100x duplicate flood<br/>+ failure mode toggles"| API
    Chaos -.->|"Mid-batch docker kill<br/>/ SIGTERM recovery test"| Worker
```

---

## 3. Sequence Diagrams

### 3.1 Phase 1: Ingestion, Idempotency & Atomic ACID Commit

```mermaid
sequenceDiagram
    autonumber
    actor Client as Mobile / Merchant App
    participant API as FastAPI (app/main.py)
    participant Redis as Redis 7
    participant PG as PostgreSQL 16

    Client->>API: POST /v1/settle (Idempotency-Key: req_998877)
    API->>Redis: GET idem:req_998877

    alt Cache Hit (Ghost Timeout Retry)
        Redis-->>API: Cached response JSON
        API-->>Client: 200 OK (< 2ms, no DB hit)
    else Cache Miss
        Redis-->>API: nil
        API->>PG: BEGIN — INSERT transactions (status='PROCESSING')
        alt In-Flight Duplicate Race (~1ms apart)
            PG-->>API: UniqueViolationError
            API-->>Client: 409 Conflict (Request in progress)
        else First Request
            API->>PG: SELECT accounts ORDER BY account_id FOR UPDATE (A-Z lock)
            API->>PG: Deduct sender, credit receiver (NUMERIC 12,2)
            API->>PG: UPDATE transactions SET status='ACCEPTED', response_payload
            API->>PG: INSERT outbox_events (status='PENDING')
            API->>PG: COMMIT (Atomic — avoids dual-write)
            API->>Redis: SETEX idem:req_998877 (TTL 24h)
            API-->>Client: 200 OK (Committed response)
        end
    end
```

### 3.2 Phase 2: Async Settlement Worker, Lock Release, Backoff & Circuit Breaker

```mermaid
sequenceDiagram
    autonumber
    participant Worker as Worker (app/worker.py)
    participant Redis as Redis 7
    participant PG as PostgreSQL 16
    participant Bank as Partner Bank API (IOB)

    loop Every 500ms (until SIGTERM/SIGINT graceful drain)
        Worker->>Redis: GET circuit:partner_bank
        alt Circuit is OPEN
            Redis-->>Worker: OPEN
            Note over Worker: Sleep 5s and skip polling
        else Circuit is CLOSED
            Redis-->>Worker: CLOSED / nil
            Worker->>PG: Claim batch (FOR UPDATE SKIP LOCKED)<br/>ORDER BY next_retry_at, created_at LIMIT 10<br/>& immediately mark 'IN_PROGRESS' (releases DB lock)
            PG-->>Worker: Claimed batch of events (up to 10)

            loop For each event in batch
                Worker->>Bank: HTTP POST settlement (httpx timeout 3.0s)

                alt Partner Returns 200 OK
                    Bank-->>Worker: 200 OK
                    Worker->>PG: UPDATE outbox_events SET status='SETTLED'
                    Worker->>Redis: DEL fail_count:partner_bank
                else Partner Fails (500 / Timeout / Error)
                    Bank-->>Worker: Error / Timeout
                    Worker->>Redis: INCR fail_count:partner_bank
                    opt Consecutive Failures >= 5
                        Worker->>Redis: SETEX circuit:partner_bank = OPEN (TTL 30s)
                    end
                    alt retry_count < 3
                        Note over Worker: delay = 2^retry_count + Uniform(0.1, 0.5)s
                        Worker->>PG: UPDATE outbox_events SET status='PENDING',<br/>retry_count += 1, next_retry_at
                    else retry_count >= 3 (Exhausted)
                        Worker->>PG: UPDATE outbox_events SET status='DEAD_LETTER', last_error
                    end
                end
            end
        end
    end
```

### 3.3 Phase 3: Post-Failure AI Ops Triage (DLQ)

```mermaid
sequenceDiagram
    autonumber
    actor Ops as Ops Engineer / Trigger
    participant API as FastAPI (app/main.py)
    participant PG as PostgreSQL 16
    participant PII as mask_pii() (core_utils.py)
    participant LLM as Gemini / MOCK_MODE

    Ops->>API: POST /v1/ops/triage-dlq (or Event-Driven Trigger)
    API->>PG: SELECT * FROM outbox_events<br/>WHERE status='DEAD_LETTER' AND ai_triage_summary IS NULL
    PG-->>API: Raw DLQ rows + last_error + trace_id logs
    API->>PII: mask_pii(payload)
    PII-->>API: Scrubbed payload (ACCT_****1234, [REDACTED])
    API->>LLM: Analyze failure & enforce JSON schema
    LLM-->>API: {failure_category, is_safe_to_replay,<br/>root_cause_summary, compliance_audit_note}
    API->>PG: UPDATE outbox_events SET ai_triage_summary = JSONB
    API-->>Ops: Structured Triage & Audit Report
```

---

## 4. Two-Plane Cloud Architecture Blueprint (AWS Free Tier + Databricks Free Edition)

```mermaid
flowchart LR
    subgraph AWS["AWS Operational Plane (Zero-Cost OLTP · Real-Time)"]
        CC["Payment Request<br/>(Mobile / Merchant / Paytm)"]
        LA["AWS Lambda — API<br/>(FastAPI · Function URL)"]
        Upstash[("Upstash Redis<br/>Idempotency & Circuit Breaker")]
        Neon[("Neon PostgreSQL<br/>ACID Ledger")]
        SQS["Amazon SQS + Native DLQ<br/>(maxReceiveCount = 3)"]
        LW["AWS Lambda — Worker<br/>(Settlement Consumer)"]
        Bank["Partner Bank API<br/>(Core Banking / IOB)"]
        CW["Amazon CloudWatch<br/>(DLQ Alarm > 1 min)"]
        S3[("Amazon S3 Audit Bucket<br/>5 GB Free · Raw JSON")]

        CC --> LA
        LA <--> Upstash
        LA <--> Neon
        LA --> SQS
        LA -.->|"Raw audit JSON"| S3
        SQS --> LW
        LW --> Bank
        SQS -.->|"DLQ > 1 min"| CW
        LW -.->|"Archive settled / DLQ JSON"| S3
    end

    subgraph DBX["Databricks Free Edition Plane (OLAP Lakehouse & AI Analytics)"]
        Vol[("Unity Catalog Volume<br/>/Volumes/workspace/<br/>settlement_prod/raw_events")]
        Bronze["Bronze Table<br/>bronze_settlement_events<br/>(read_files + _rescued_data)"]
        Silver["Silver Table<br/>silver_reconciled_ledger<br/>(DECIMAL(12,2), dedup, PII mask,<br/>EXPECT amount > 0 DROP ROW)"]
        Gold["Gold Tables<br/>gold_partner_sla_metrics<br/>gold_dlq_summary"]
        AISQL["ai_query() / AI Playground<br/>(DLQ Root-Cause Triage)"]
        Genie["SQL Dashboard & AI Genie<br/>(2X-Small Serverless SQL Warehouse)"]

        Vol --> Bronze --> Silver --> Gold
        Gold --> AISQL --> Genie
        Gold --> Genie
    end

    S3 ==>|"Databricks SDK / REST API<br/>(No direct external mount on Free Edition)"| Vol
```

### 4.1 Local-to-Cloud Component Mapping

| Responsibility | Local Docker Stack | AWS Operational Plane (OLTP) | Databricks Free Edition Plane (OLAP) |
|---|---|---|---|
| **API & Ledger Logic** | `api` container (`app/main.py`) | AWS Lambda (API) + Lambda Function URL | N/A |
| **ACID Ledger Store** | PostgreSQL 16 (`init.sql`) | Neon (serverless PostgreSQL) | Silver: `silver_reconciled_ledger` (deduped, `DECIMAL(12,2)`, PII masked) |
| **Idempotency & Circuit Breaker** | Redis 7 (`idem:{key}`, `circuit:partner_bank`) | Upstash (serverless Redis) | N/A |
| **Async Delivery & DLQ** | `outbox_events` + `app/worker.py` (`SKIP LOCKED`) | Amazon SQS + Native DLQ (`maxReceiveCount = 3`) + AWS Lambda (Worker) | Gold: `gold_partner_sla_metrics`, `gold_dlq_summary` |
| **Audit & Cold Storage** | `transactions` & `outbox_events` JSONB | Amazon S3 (5 GB free raw JSON archive) | Unity Catalog Managed Volume (`/Volumes/workspace/settlement_prod/raw_events`) via SDK/REST |
| **Monitoring & Alerts** | `GET /v1/ops/dashboard` + `chaos_test.py` | Amazon CloudWatch (DLQ alarm > 1 min) | 2X-Small Serverless SQL Warehouse + SQL Dashboard |
| **AI Triage & Queries** | `mask_pii()` → Gemini / `MOCK_MODE` | Raw failure JSON archived to S3 | Lakeflow `bronze_settlement_events` (`_rescued_data`) → `ai_query()` + AI Genie |

---

## 5. Local Infrastructure Specifications

### 5.1 `requirements.txt`

```text
fastapi==0.115.0
uvicorn[standard]==0.30.6
asyncpg==0.29.0
redis==5.0.8
httpx==0.27.2
pydantic==2.9.2
google-genai==0.3.0
```

### 5.2 `Dockerfile`

```dockerfile
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ./app ./app
```

### 5.3 `docker-compose.yml`

```yaml
services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: bank_admin
      POSTGRES_PASSWORD: secret_password
      POSTGRES_DB: settlement_db
    ports:
      - "5432:5432"
    volumes:
      - ./init.sql:/docker-entrypoint-initdb.d/init.sql
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U bank_admin -d settlement_db"]
      interval: 3s
      timeout: 3s
      retries: 5

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 3s
      timeout: 3s
      retries: 5

  api:
    build: .
    command: uvicorn app.main:app --host 0.0.0.0 --port 8000
    ports:
      - "8000:8000"
    environment:
      DATABASE_URL: postgresql://bank_admin:secret_password@postgres:5432/settlement_db
      REDIS_URL: redis://redis:6379/0
      GEMINI_API_KEY: ${GEMINI_API_KEY:-MOCK_MODE}
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    restart: unless-stopped

  worker:
    build: .
    command: python -m app.worker
    stop_grace_period: 15s
    environment:
      DATABASE_URL: postgresql://bank_admin:secret_password@postgres:5432/settlement_db
      REDIS_URL: redis://redis:6379/0
      PARTNER_BANK_URL: http://api:8000/mock-partner-bank
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    restart: unless-stopped
```

> **Note:** Switch `restart: unless-stopped` to `restart: always` if you want containers to restart after a host reboot even when manually stopped.

### 5.4 Environment Variables Matrix

| Variable | Service | Default | Required | Description |
|---|---|---|---|---|
| `DATABASE_URL` | `api`, `worker` | `postgresql://bank_admin:secret_password@postgres:5432/settlement_db` | Yes | Async PostgreSQL connection string for `asyncpg`. |
| `REDIS_URL` | `api`, `worker` | `redis://redis:6379/0` | Yes | Redis connection URL for idempotency & circuit breaker keys. |
| `GEMINI_API_KEY` | `api` | `MOCK_MODE` | No | Gemini API key. Unset or `MOCK_MODE` forces deterministic offline AI responses. |
| `PARTNER_BANK_URL` | `worker` | `http://api:8000/mock-partner-bank` | Yes | Target URL for outbound settlement delivery. |
| `POLL_INTERVAL_MS` | `worker` | `500` | No | Delay between idle polling loops. |
| `BATCH_SIZE` | `worker` | `10` | No | Max rows claimed per `SKIP LOCKED` query. |
| `PARTNER_TIMEOUT_SEC` | `worker` | `3.0` | No | Hard `httpx` timeout per outbound partner request. |
| `MAX_RETRIES` | `worker` | `3` | No | Failed attempts before escalating event to `DEAD_LETTER`. |
| `CIRCUIT_FAILURE_THRESHOLD` | `worker` | `5` | No | Consecutive failures required to open `circuit:partner_bank`. |
| `CIRCUIT_OPEN_TTL_SEC` | `worker` | `30` | No | Seconds circuit remains `OPEN` before allowing retry probes. |

---

## 6. Core Architectural Defenses Summary

1. **Deadlock Prevention:** Deterministic alphabetical row lock ordering (`ORDER BY account_id FOR UPDATE`) prevents cyclic wait deadlocks between reciprocal concurrent transfers (e.g., `A→B` and `B→A` simultaneously).
2. **Dual-Write Elimination:** Transactional Outbox commits ledger balances, idempotency audit row, and settlement event in one atomic PostgreSQL transaction.
3. **Cascading Failure & Lock Protection:** Redis Circuit Breaker (`5` failures → `OPEN` for `30s`), `httpx` timeout (`3.0s`), `SKIP LOCKED` + immediate `IN_PROGRESS` claim to release DB locks before HTTP calls, and exponential backoff with jitter (`delay = 2^retry_count + Uniform(0.1, 0.5)s`).
4. **Graceful Drain (`SIGTERM` / `SIGINT`):** Signal handlers toggle `shutdown_event = asyncio.Event()` between polling cycles so the worker finishes its active batch and closes pools cleanly within `stop_grace_period: 15s`.
5. **AI Restraint, Compliance & Closed-Loop Recovery:** Zero LLM calls in the hot payment path; AI is isolated to post-failure, PII-masked DLQ triage producing strict structured JSON to drive **Replay** or **Compensating Refund** recovery.
