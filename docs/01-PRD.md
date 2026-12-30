# S-Gate: Settlement & Reconciliation Gateway — Product Requirements Document (PRD)

| Field | Value |
|---|---|
| **Product Name** | S-Gate (Settlement & Reconciliation Gateway) |
| **Document ID** | `SGATE-PRD-001` |
| **Version** | `1.0.0` |
| **Status** | Approved for Implementation |
| **Domain** | BFSI — Payment Settlement, Ledger Reconciliation & AIOps |
| **Core Stack** | Python 3.12, FastAPI, PostgreSQL 16 (`asyncpg`), Redis 7, `httpx`, Pydantic v2, Gemini (`google-genai` / `MOCK_MODE`) |
| **Related Docs** | [02-ARCHITECTURE.md](./02-ARCHITECTURE.md) · [03-DATABASE_SCHEMA.md](./03-DATABASE_SCHEMA.md) · [04-API_SPEC.md](./04-API_SPEC.md) · [05-WORKER_AND_RESILIENCE.md](./05-WORKER_AND_RESILIENCE.md) · [06-AI_OPS_AND_COMPLIANCE.md](./06-AI_OPS_AND_COMPLIANCE.md) · [07-TESTING_DEMO_AND_RUNBOOK.md](./07-TESTING_DEMO_AND_RUNBOOK.md) |

---

## 1. Executive Summary

S-Gate is a fault-tolerant, event-driven settlement gateway and post-failure AI incident-triage engine built for BFSI workloads. It sits between an **Upstream Payment Initiator** (mobile app or merchant portal) and a **Downstream Core Banking / Partner Settlement API** (e.g., IOB), acting as the reliability boundary that guarantees funds are **never lost** and **never double-charged**.

The product pairs two strictly separated concerns:

1. **Deterministic Financial Core (Hot Path & Settlement Path):** Guarantees idempotency, ACID ledger consistency, deadlock-free row locking, atomic transactional outbox emission, exponential backoff with jitter, and circuit breaking.
2. **Isolated AI Ops Intelligence Layer (Post-Failure Path):** Reads PII-masked `DEAD_LETTER` records and live Redis error metrics to generate structured, schema-validated JSON triage and compliance audit notes. The LLM is strictly excluded from synchronous money movement.

---

## 2. Operational Scenario & Problem Statement

In banking and financial services (such as a retail bank or payment aggregator like Razorpay or Stripe processing thousands of merchant payouts or UPI/NEFT settlements per minute), networks drop, servers crash mid-request, partner banks stall, and clients retry unpredictably.

### 2.1 The 4 Real-World Failure Modes

| ID | Failure Mode | Real-World Trigger | Impact Without Protection | S-Gate Architectural Defense |
|---|---|---|---|---|
| **FM-1** | **The "Ghost Timeout"** (Duplicate Requests) | User clicks "Pay ₹5,000." Server deducts balance and sends `HTTP 200 OK`, but the mobile network drops before delivery. Client auto-retries 2s later. | Customer is double-charged ₹10,000. | Redis idempotency fast-gate (`idem:{key}`, 24h TTL) + PostgreSQL `UNIQUE` constraint on `idempotency_key` + `PROCESSING` conflict guard (`409 Conflict`). |
| **FM-2** | **The "Mid-Air Crash"** (Dual-Write Problem) | API updates account balance in PostgreSQL, then crashes or loses connectivity right before calling the partner bank HTTP endpoint on the next line. | Money is deducted locally, partner bank is never notified, transaction vanishes. | **Transactional Outbox** — account balance mutation, `transactions` log (`ACCEPTED`), and `outbox_events` row (`PENDING`) commit in a single PostgreSQL ACID transaction. |
| **FM-3** | **The "Flaky Partner"** (Cascading Failure) | Downstream partner bank API goes down for 10 minutes or hangs for 30s per call; workers keep retrying blindly while holding DB locks. | Database connection pool exhaustion crashes the entire gateway. | Immediate `IN_PROGRESS` lock release before outbound HTTP, `httpx` `3.0s` timeout, exponential backoff with jitter, and a **Redis Circuit Breaker** (`5` failures → `OPEN` for `30s`). |
| **FM-4** | **The "3:00 AM Support Nightmare"** (Unstructured Ops Triage) | Hundreds of payouts fail overnight with raw rejection codes (`ERR_ACCT_FROZEN`, `SCHEMA_MISMATCH`, `GATEWAY_TIMEOUT`). | On-call engineers manually parse thousands of JSON logs to separate safe retries from compliance escalations. | Post-failure **AI Ops Co-Pilot** reads PII-masked `DEAD_LETTER` records and outputs structured triage and compliance audit JSON to guide recovery. |

---

## 3. Target Users & Personas

| Persona | Goal | Primary Interactions |
|---|---|---|
| **Upstream Payment Initiator** (Mobile App / Merchant Portal) | Submit transfers reliably and receive deterministic responses even across retries and network drops. | `POST /v1/settle` with `Idempotency-Key` |
| **On-Call / Ops Engineer** | Quickly diagnose outages, inspect circuit breaker state, triage `DEAD_LETTER` events, and safely execute replays or compensating refunds. | `GET /v1/ops/dashboard`, `GET /v1/ops/incident-brief`, `POST /v1/ops/triage-dlq`, `POST /v1/ops/resolve-dlq/{event_id}` |
| **Compliance / Audit Reviewer** | Verify immutable ledger balance integrity, confirm PII redaction before external AI calls, and read plain-English audit trails for failed settlements. | `outbox_events.ai_triage_summary`, `transactions` ledger log |
| **Developer / Evaluator** | Run the stack locally in one command, inject partner failures, execute chaos tests, and inspect interactive API contracts. | `docker-compose.yml`, `POST /mock-partner-bank`, `demo.sh`, `tests/chaos_test.py`, `GET /docs` |

---

## 4. Functional Requirements (FR)

### 4.1 Settlement Ingestion & Ledger Core

| Req ID | Requirement | Acceptance Criteria |
|---|---|---|
| **FR-001** | **Idempotent Settlement Submission** | `POST /v1/settle` requires header `Idempotency-Key`. A repeat request for a completed key returns the exact original response JSON from Redis (`idem:{key}`) in `<2ms` without hitting PostgreSQL. |
| **FR-002** | **In-Flight Duplicate Protection** | Two concurrent requests arriving with the same `Idempotency-Key` before the first commits must result in one succeeding and the other receiving `HTTP 409 Conflict` via PostgreSQL `UNIQUE` violation on `transactions.idempotency_key` (`status = 'PROCESSING'`). |
| **FR-003** | **Deadlock-Free Balance Mutation** | Sender and receiver accounts must be locked using deterministic alphabetical ordering (`SELECT ... ORDER BY account_id FOR UPDATE`) before debiting/crediting. |
| **FR-004** | **Fixed-Point Financial Precision** | All monetary values must use `NUMERIC(12, 2)` in PostgreSQL and `Decimal` in Python/Pydantic. Binary floats (`float`) are strictly prohibited in ledger math and schemas. |
| **FR-005** | **Balance & Amount Invariants** | Database `CHECK` constraints enforce `accounts.balance >= 0` and `transactions.amount > 0`. Insufficient funds return a clean client error (`422` / `400`) without mutating balances or emitting an outbox event. |
| **FR-006** | **Atomic Transactional Outbox** | Account balance updates, updating `transactions.status` to `'ACCEPTED'`, storing `response_payload`, and inserting `outbox_events` (`status = 'PENDING'`) commit inside a single ACID transaction. |
| **FR-007** | **Idempotency Cache Population** | Immediately after successful `COMMIT`, API writes the committed response JSON to Redis with `SETEX idem:{key} 86400` (24-hour TTL). |

### 4.2 Asynchronous Settlement Worker & Partner Resilience

| Req ID | Requirement | Acceptance Criteria |
|---|---|---|
| **FR-008** | **Lock-Free Polling & Claiming** | Worker polls every `500ms` (batch limit `10`) using `FOR UPDATE SKIP LOCKED ORDER BY next_retry_at, created_at`, immediately transitions rows to `IN_PROGRESS`, and commits to release DB locks **before** making HTTP calls. |
| **FR-009** | **Bounded Partner Timeouts** | Outbound partner HTTP requests use `httpx` with a hard `3.0s` timeout. |
| **FR-010** | **Circuit Breaker Protection** | Track consecutive partner failures in Redis (`fail_count:partner_bank`). At `>= 5` consecutive failures, set `circuit:partner_bank = OPEN` with `30s` TTL. While `OPEN`, worker sleeps `5s` and skips polling. Any `200 OK` resets `fail_count:partner_bank`. |
| **FR-011** | **Exponential Backoff with Jitter** | On transient failure with `retry_count < 3`, transition event back to `PENDING`, increment `retry_count`, and schedule `next_retry_at = NOW() + 2^retry_count + Uniform(0.1, 0.5)` seconds. |
| **FR-012** | **Dead Letter Queue (DLQ) Escalation** | On failure when `retry_count >= 3` (or non-retryable rejection where configured), transition event to `DEAD_LETTER` and record `last_error`. |
| **FR-013** | **Graceful Drain on Shutdown** | On `SIGTERM` or `SIGINT`, worker stops claiming new batches, finishes its active in-flight batch, commits final row states, closes DB/Redis pools, and exits cleanly within Docker's `stop_grace_period: 15s`. |
| **FR-014** | **Controllable Partner Simulator** | `POST /mock-partner-bank` simulates partner responses and supports chaos toggles: `?fail_mode=500`, `?fail_mode=timeout`, and `?fail_mode=invalid_account`. |

### 4.3 Closed-Loop DLQ Recovery & Operations

| Req ID | Requirement | Acceptance Criteria |
|---|---|---|
| **FR-015** | **Immutable Ledger Rule** | Accepted ledger rows are **never deleted or overwritten** in-place to hide failures. Recovery must be forward-only. |
| **FR-016** | **Path A — Replay Recovery** | When `is_safe_to_replay: true`, `POST /v1/ops/resolve-dlq/{event_id}` resets the `outbox_events` row from `DEAD_LETTER` back to `PENDING` with `retry_count = 0` and `next_retry_at = NOW()` while leaving `transactions.status = 'ACCEPTED'` intact. |
| **FR-017** | **Path B — Compensating Refund Recovery** | When `is_safe_to_replay: false`, `POST /v1/ops/resolve-dlq/{event_id}` executes an atomic compensating refund: marks original `transactions` row as `REVERSED`, credits the original sender (`+amount`), inserts a separate refund ledger entry so books balance to the exact paisa, and emits a reversal notification record. |
| **FR-018** | **Live Operational Dashboard** | `GET /v1/ops/dashboard` returns live counts by state (`ACCEPTED`, `PENDING`, `IN_PROGRESS`, `SETTLED`, `DEAD_LETTER`, `REVERSED`), `circuit:partner_bank` state, and persisted AI triage summaries. |

### 4.4 AI Ops Intelligence & Compliance

| Req ID | Requirement | Acceptance Criteria |
|---|---|---|
| **FR-019** | **PII Redaction Gate** | Every payload and log excerpt passes through `mask_pii()` in `app/core_utils.py` before any LLM call (e.g., `ACCT_****1234`, `[REDACTED]`). |
| **FR-020** | **DLQ Triage Agent** | `POST /v1/ops/triage-dlq` processes untriaged `DEAD_LETTER` rows (`ai_triage_summary IS NULL`), invokes Gemini (or `MOCK_MODE`), persists structured JSON to `outbox_events.ai_triage_summary`, and returns the audit report. |
| **FR-021** | **Live Incident Brief** | `GET /v1/ops/incident-brief` aggregates Redis error metrics and recent `DEAD_LETTER` rows into prioritized operations guidance. |
| **FR-022** | **Offline Demo Safety (`MOCK_MODE`)** | When `GEMINI_API_KEY` is unset or equals `MOCK_MODE`, the system returns deterministic, schema-compliant JSON without making external network calls. |

---

## 5. Non-Functional Requirements (NFR) & SLO Targets

| Category | ID | Target / Constraint |
|---|---|---|
| **Latency (Idempotency Hit)** | NFR-001 | Redis fast-gate hit (`GET idem:{key}`) responds in `< 2ms` p95 (excluding network transit). |
| **Latency (Partner Timeout)** | NFR-002 | Outbound worker HTTP calls abort strictly at `3.0s`. |
| **Consistency** | NFR-003 | **Exact paisa conservation:** Sum of all account balances before and after any sequence of valid settlements + compensating refunds equals the exact initial seed sum (`105000.00`). |
| **Concurrency Safety** | NFR-004 | Survives 50–100 concurrent duplicate requests with identical `Idempotency-Key` alongside 20 unique concurrent transfers with zero duplicate debits and zero PostgreSQL deadlocks. |
| **Crash Resilience** | NFR-005 | Survives mid-batch `docker kill` of the worker container with zero lost transactions and full recovery upon restart. |
| **AI Isolation** | NFR-006 | Zero LLM calls occur inside `POST /v1/settle` or `app/worker.py`. |
| **Security & Privacy** | NFR-007 | Zero unmasked account numbers, owner PII, or API secrets sent to Gemini prompts or logged in plaintext. |
| **Portability** | NFR-008 | Entire local stack boots with `docker compose up --build` with zero external cloud credentials required (`MOCK_MODE` default). |

---

## 6. Status Glossary & Naming Convention

> **Important Convention:** `ACCEPTED` on `transactions` strictly means funds are reserved and committed locally in the gateway ledger. `SETTLED` on `outbox_events` strictly means the downstream partner bank confirmed final cash transfer.

| Entity | Status Value | Meaning | Terminal? |
|---|---|---|---|
| `transactions` | `PROCESSING` | Idempotency claim inserted; awaiting balance lock & commit. | No |
| `transactions` | `ACCEPTED` | Ledger debit/credit committed locally and outbox event created. | No (may become `REVERSED`) |
| `transactions` | `FAILED` | Local processing rejected before commit (e.g., invalid/insufficient funds) or explicitly failed. | Yes |
| `transactions` | `REVERSED` | Compensating refund executed after permanent partner rejection. | Yes |
| `outbox_events` | `PENDING` | Awaiting worker pickup or scheduled retry (`next_retry_at`). | No |
| `outbox_events` | `IN_PROGRESS` | Claimed by worker; DB lock released while HTTP call is in flight. | No |
| `outbox_events` | `SETTLED` | Downstream partner bank returned `HTTP 200 OK`. | Yes |
| `outbox_events` | `DEAD_LETTER` | Retries exhausted (`retry_count >= 3`); awaiting AI triage and ops resolution. | No (resolved via Replay or Refund) |

*(Note: The companion legacy file [DIAGRAMS.md](./DIAGRAMS.md) uses `COMPLETED` in two diagram labels; `ACCEPTED` is the canonical status enforced by `init.sql` and all specs in this suite.)*

---

## 7. Scope & Non-Goals

### In Scope (MVP — Local Docker Stack)
* 4-service Docker Compose stack (`postgres`, `redis`, `api`, `worker`).
* Idempotent settlement ingestion, transactional outbox, async worker, circuit breaker, chaos simulator.
* Closed-loop DLQ resolution (Replay & Compensating Refund).
* PII-masked Gemini triage with deterministic `MOCK_MODE` fallback.
* Automated chaos test (`tests/chaos_test.py`) and single-command demo (`demo.sh`).
* Reference blueprint for Two-Plane Cloud Deployment (AWS Free Tier + Databricks Free Edition).

### Out of Scope (Non-Goals for MVP)
* Real bank rails integration (UPI/NEFT/RTGS/IMPS live credentials).
* Full OAuth2/JWT user authentication or multi-tenant RBAC.
* Frontend React/SPA dashboard (Swagger UI `/docs` + `GET /v1/ops/dashboard` JSON serve operational walkthroughs).
* Multi-currency FX conversion (single currency `INR` / ₹ assumed).
* Rust/PyO3 native compilation of `core_utils.py` (seam is preserved for future swap).

---

## 8. Enterprise & Interview Positioning

| What Most Candidates Build | What S-Gate Proves |
|---|---|
| Pure AI chatbot / RAG wrapper that breaks under concurrency or cost questions | **Production-grade engineering:** Survives crashes, race conditions, and duplicate floods |
| Happy-path APIs assuming downstream calls always return `200 OK` | **Real-world BFSI readiness:** Idempotency, transactional outboxes, circuit breakers, and compensating refunds |
| LLMs forced into math, balance checks, or schema validation | **Architectural maturity (AIOps):** AI strictly scoped to unstructured stack traces, triage, and compliance audit summaries |

* **Cloud Certification Bonus:** The Two-Plane Cloud blueprint (AWS Free Tier + Databricks Free Edition) demonstrates Unity Catalog Volumes, Delta Lake ACID merges, Lakeflow/DLT Data Quality Expectations, Serverless SQL Warehouses, `ai_query()`, and AI Genie.
