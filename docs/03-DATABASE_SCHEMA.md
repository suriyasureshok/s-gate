# S-Gate: Data Model, Ledger Invariants & Redis Schema Specification

| Field | Value |
|---|---|
| **Document ID** | `SGATE-DATA-003` |
| **Version** | `1.0.0` |
| **Database Engine** | PostgreSQL 16 (via `asyncpg`), Redis 7 (via `redis-py`) |
| **Related Docs** | [01-PRD.md](./01-PRD.md) · [02-ARCHITECTURE.md](./02-ARCHITECTURE.md) · [04-API_SPEC.md](./04-API_SPEC.md) · [05-WORKER_AND_RESILIENCE.md](./05-WORKER_AND_RESILIENCE.md) |

---

## 1. Financial & Concurrency Design Rules

1. **Fixed-Point Money Only:** All monetary columns use `NUMERIC(12, 2)` in PostgreSQL and `Decimal` in Python/Pydantic. Floating-point types (`REAL`, `DOUBLE PRECISION`, Python `float`) are prohibited.
2. **Database-Level Invariants:** `CHECK (balance >= 0)` on `accounts` and `CHECK (amount > 0)` on `transactions` act as the final defense even if application validation has a bug.
3. **Immutable Ledger Entries:** Never `DELETE` or overwrite accepted monetary records to hide failures. Reversals are executed via forward-only state transitions (`ACCEPTED` → `REVERSED`) plus a separate compensating credit entry.
4. **Partial Indexing Over Full `status` B-Trees:** Because >99% of historical rows settle into `ACCEPTED` / `SETTLED`, partial indexes keep active polling and ops triage queries tiny and RAM-resident.
5. **Lock-Free Outbound I/O:** Worker transactions claim `PENDING` rows with `FOR UPDATE SKIP LOCKED`, immediately mark them `IN_PROGRESS`, and **commit** before calling the partner bank HTTP endpoint.

---

## 2. Canonical Schema (`init.sql`)

```sql
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1. Accounts Ledger
CREATE TABLE accounts (
    account_id VARCHAR(50) PRIMARY KEY,
    owner_name VARCHAR(100) NOT NULL,
    balance NUMERIC(12, 2) NOT NULL CHECK (balance >= 0),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- 2. Idempotent Transactions Log
CREATE TABLE transactions (
    tx_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key VARCHAR(100) UNIQUE NOT NULL,
    trace_id VARCHAR(100) NOT NULL,
    from_account VARCHAR(50) REFERENCES accounts(account_id),
    to_account VARCHAR(50) REFERENCES accounts(account_id),
    amount NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    status VARCHAR(20) NOT NULL CHECK (status IN ('PROCESSING', 'ACCEPTED', 'FAILED', 'REVERSED')),
    response_payload JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- 3. Transactional Outbox & Dead Letter Queue (DLQ)
CREATE TABLE outbox_events (
    event_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    tx_id UUID REFERENCES transactions(tx_id),
    trace_id VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'IN_PROGRESS', 'SETTLED', 'DEAD_LETTER')),
    retry_count INT NOT NULL DEFAULT 0,
    next_retry_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    last_error TEXT,
    ai_triage_summary JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Refined Partial Indexes (tiny, cache-resident, matched to query ORDER BY)
CREATE INDEX idx_outbox_poll
    ON outbox_events (next_retry_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX idx_outbox_dlq_untriaged
    ON outbox_events (created_at)
    WHERE status = 'DEAD_LETTER' AND ai_triage_summary IS NULL;

CREATE INDEX idx_tx_processing
    ON transactions (created_at)
    WHERE status = 'PROCESSING';

CREATE INDEX idx_tx_failed
    ON transactions (created_at)
    WHERE status = 'FAILED';

-- Seed test accounts for immediate verification (Total system liquidity = 105,000.00)
INSERT INTO accounts (account_id, owner_name, balance) VALUES
('ACC_MERCHANT_01', 'Apex Retail Pvt Ltd', 100000.00),
('ACC_VENDOR_99', 'Global Logistics Corp', 5000.00);
```

---

## 3. Entity Relationship Diagram

```mermaid
erDiagram
    ACCOUNTS ||--o{ TRANSACTIONS : "from_account"
    ACCOUNTS ||--o{ TRANSACTIONS : "to_account"
    TRANSACTIONS ||--o{ OUTBOX_EVENTS : "tx_id"

    ACCOUNTS {
        varchar(50) account_id PK
        varchar(100) owner_name
        numeric(12_2) balance "CHECK >= 0"
        timestamptz updated_at
    }

    TRANSACTIONS {
        uuid tx_id PK
        varchar(100) idempotency_key UK
        varchar(100) trace_id
        varchar(50) from_account FK
        varchar(50) to_account FK
        numeric(12_2) amount "CHECK > 0"
        varchar(20) status "PROCESSING | ACCEPTED | FAILED | REVERSED"
        jsonb response_payload
        timestamptz created_at
    }

    OUTBOX_EVENTS {
        uuid event_id PK
        uuid tx_id FK
        varchar(100) trace_id
        jsonb payload
        varchar(20) status "PENDING | IN_PROGRESS | SETTLED | DEAD_LETTER"
        int retry_count "DEFAULT 0"
        timestamptz next_retry_at
        text last_error
        jsonb ai_triage_summary
        timestamptz created_at
    }
```

---

## 4. Table-by-Table Column Dictionary

### 4.1 `accounts`

| Column | Type | Nullable | Constraints / Default | Purpose |
|---|---|---|---|---|
| `account_id` | `VARCHAR(50)` | No | `PRIMARY KEY` | Stable account identifier (e.g., `ACC_MERCHANT_01`). |
| `owner_name` | `VARCHAR(100)` | No | `NOT NULL` | Legal entity / customer name (must be masked before LLM calls). |
| `balance` | `NUMERIC(12, 2)` | No | `CHECK (balance >= 0)` | Current available balance in INR (`₹`). |
| `updated_at` | `TIMESTAMPTZ` | Yes | `DEFAULT NOW()` | Timestamp of last committed balance mutation. |

### 4.2 `transactions`

| Column | Type | Nullable | Constraints / Default | Purpose |
|---|---|---|---|---|
| `tx_id` | `UUID` | No | `PRIMARY KEY DEFAULT uuid_generate_v4()` | Internal unique transaction ID. |
| `idempotency_key` | `VARCHAR(100)` | No | `UNIQUE NOT NULL` | Client-supplied key enforcing exactly-once local ledger creation. |
| `trace_id` | `VARCHAR(100)` | No | `NOT NULL` | Distributed correlation ID linking API, worker, logs, and AI triage. |
| `from_account` | `VARCHAR(50)` | Yes | `FK -> accounts(account_id)` | Sender account debited on settlement (or receiver debited on refund). |
| `to_account` | `VARCHAR(50)` | Yes | `FK -> accounts(account_id)` | Receiver account credited on settlement (or original sender on refund). |
| `amount` | `NUMERIC(12, 2)` | No | `CHECK (amount > 0)` | Strictly positive transfer amount. |
| `status` | `VARCHAR(20)` | No | `CHECK IN (...)` | Lifecycle state (`PROCESSING`, `ACCEPTED`, `FAILED`, `REVERSED`). |
| `response_payload` | `JSONB` | Yes | — | Cached canonical API response returned on replay/audit. |
| `created_at` | `TIMESTAMPTZ` | Yes | `DEFAULT NOW()` | Creation timestamp. |

### 4.3 `outbox_events`

| Column | Type | Nullable | Constraints / Default | Purpose |
|---|---|---|---|---|
| `event_id` | `UUID` | No | `PRIMARY KEY DEFAULT uuid_generate_v4()` | Unique outbox event ID. |
| `tx_id` | `UUID` | Yes | `FK -> transactions(tx_id)` | Parent ledger transaction. |
| `trace_id` | `VARCHAR(100)` | No | `NOT NULL` | Correlation ID propagated to partner bank & logs. |
| `payload` | `JSONB` | No | `NOT NULL` | Partner settlement instruction JSON. |
| `status` | `VARCHAR(20)` | No | `DEFAULT 'PENDING'`, `CHECK IN (...)` | Delivery state (`PENDING`, `IN_PROGRESS`, `SETTLED`, `DEAD_LETTER`). |
| `retry_count` | `INT` | No | `DEFAULT 0` | Number of failed delivery attempts so far. |
| `next_retry_at` | `TIMESTAMPTZ` | Yes | `DEFAULT NOW()` | Earliest time worker may re-claim the row. |
| `last_error` | `TEXT` | Yes | — | Raw partner error / HTTP status / timeout message for AI triage. |
| `ai_triage_summary` | `JSONB` | Yes | — | Structured JSON output from Gemini / `MOCK_MODE`. `NULL` means untriaged. |
| `created_at` | `TIMESTAMPTZ` | Yes | `DEFAULT NOW()` | Event creation timestamp. |

---

## 5. State Transition Matrices

### 5.1 `transactions.status`

| From State | To State | Trigger | Allowed? |
|---|---|---|---|
| *(none)* | `PROCESSING` | First `POST /v1/settle` inserts idempotency claim | Yes |
| `PROCESSING` | `ACCEPTED` | Balance locked, mutated, and outbox row inserted in same TX | Yes |
| `PROCESSING` | `FAILED` | Validation failure (e.g., insufficient funds / unknown account) | Yes (or TX rolled back) |
| `ACCEPTED` | `REVERSED` | `POST /v1/ops/resolve-dlq/{event_id}` executes Path B (Compensating Refund) | Yes |
| `ACCEPTED` | `FAILED` / `PROCESSING` | — | **No** |
| `REVERSED` | *Any* | Terminal state | **No** |

### 5.2 `outbox_events.status`

| From State | To State | Trigger | Side Effects |
|---|---|---|---|
| *(none)* | `PENDING` | Atomic commit inside `POST /v1/settle` | `retry_count = 0`, `next_retry_at = NOW()` |
| `PENDING` | `IN_PROGRESS` | Worker claims batch via `SKIP LOCKED` | Immediate DB commit to release row locks |
| `IN_PROGRESS` | `SETTLED` | Partner bank returns `HTTP 200 OK` | Redis `DEL fail_count:partner_bank` |
| `IN_PROGRESS` | `PENDING` | Partner failure with `retry_count < 3` | `retry_count += 1`, `next_retry_at = NOW() + 2^n + jitter`, `last_error = err` |
| `IN_PROGRESS` | `DEAD_LETTER` | Partner failure with `retry_count >= 3` | `last_error = err`, `ai_triage_summary = NULL` |
| `DEAD_LETTER` | `PENDING` | Ops triggers Path A Replay (`is_safe_to_replay: true`) | `retry_count = 0`, `next_retry_at = NOW()` |
| `DEAD_LETTER` | `DEAD_LETTER` | AI Triage completes | Populates `ai_triage_summary` JSONB |
| `SETTLED` | *Any* | Terminal state | **No** |

---

## 6. Critical SQL Patterns

### 6.1 Deadlock-Free Settlement Transaction (`POST /v1/settle`)

```sql
BEGIN;

-- Step 1: Claim idempotency key (raises UniqueViolationError -> 409 Conflict if in-flight)
INSERT INTO transactions (idempotency_key, trace_id, from_account, to_account, amount, status)
VALUES ($1, $2, $3, $4, $5, 'PROCESSING')
RETURNING tx_id;

-- Step 2: Lock accounts in deterministic alphabetical order to prevent AB/BA deadlocks
SELECT account_id, balance
FROM accounts
WHERE account_id IN ($3, $4)
ORDER BY account_id ASC
FOR UPDATE;

-- Step 3: Verify sender balance >= $5 in application code (Decimal comparison), then mutate
UPDATE accounts SET balance = balance - $5, updated_at = NOW() WHERE account_id = $3;
UPDATE accounts SET balance = balance + $5, updated_at = NOW() WHERE account_id = $4;

-- Step 4: Finalize transaction record as ACCEPTED
UPDATE transactions
SET status = 'ACCEPTED', response_payload = $6::jsonb
WHERE tx_id = $7;

-- Step 5: Emit outbox event in same ACID transaction (eliminates dual-write)
INSERT INTO outbox_events (tx_id, trace_id, payload, status, retry_count, next_retry_at)
VALUES ($7, $2, $8::jsonb, 'PENDING', 0, NOW());

COMMIT;
```

### 6.2 Lock-Free Worker Batch Claim (`app/worker.py`)

```sql
UPDATE outbox_events
SET status = 'IN_PROGRESS'
WHERE event_id IN (
    SELECT event_id
    FROM outbox_events
    WHERE status = 'PENDING'
      AND next_retry_at <= NOW()
    ORDER BY next_retry_at ASC, created_at ASC
    LIMIT 10
    FOR UPDATE SKIP LOCKED
)
RETURNING event_id, tx_id, trace_id, payload, retry_count;
```

> Uses `idx_outbox_poll` partial index. Committing this single statement immediately releases PostgreSQL row locks before any HTTP call begins.

### 6.3 Compensating Refund Transaction (`Path B` in `resolve-dlq`)

```sql
BEGIN;

-- 1. Lock accounts alphabetically (original sender & receiver)
SELECT account_id, balance
FROM accounts
WHERE account_id IN ($from_account, $to_account)
ORDER BY account_id ASC
FOR UPDATE;

-- 2. Reverse the money movement so total system liquidity stays exact
UPDATE accounts SET balance = balance + $amount, updated_at = NOW() WHERE account_id = $from_account;
UPDATE accounts SET balance = balance - $amount, updated_at = NOW() WHERE account_id = $to_account;

-- 3. Mark original transaction as REVERSED (never delete)
UPDATE transactions SET status = 'REVERSED' WHERE tx_id = $orig_tx_id AND status = 'ACCEPTED';

-- 4. Insert compensating refund ledger entry (idempotency_key prefixed with refund:)
INSERT INTO transactions (idempotency_key, trace_id, from_account, to_account, amount, status, response_payload)
VALUES ('refund:' || $orig_tx_id::text, $trace_id, $to_account, $from_account, $amount, 'ACCEPTED', $refund_payload::jsonb);

COMMIT;
```

> **Note:** An application implementing Path B should also guard against double-refunds (idempotent on `refund:{orig_tx_id}`) so calling `resolve-dlq` twice returns the existing reversal safely.

### 6.4 Reconciliation & Paisa-Exactness Audit Queries

```sql
-- 1. Total system liquidity invariant (must equal seed sum: 105000.00)
SELECT SUM(balance) AS total_system_balance FROM accounts;

-- 2. Live ops dashboard counts
SELECT
    (SELECT COUNT(*) FROM transactions WHERE status = 'ACCEPTED') AS tx_accepted,
    (SELECT COUNT(*) FROM transactions WHERE status = 'REVERSED') AS tx_reversed,
    (SELECT COUNT(*) FROM transactions WHERE status = 'PROCESSING') AS tx_processing,
    (SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING') AS outbox_pending,
    (SELECT COUNT(*) FROM outbox_events WHERE status = 'IN_PROGRESS') AS outbox_in_progress,
    (SELECT COUNT(*) FROM outbox_events WHERE status = 'SETTLED') AS outbox_settled,
    (SELECT COUNT(*) FROM outbox_events WHERE status = 'DEAD_LETTER') AS outbox_dead_letter;

-- 3. Untriaged DLQ rows (uses idx_outbox_dlq_untriaged)
SELECT event_id, tx_id, trace_id, payload, last_error, retry_count, created_at
FROM outbox_events
WHERE status = 'DEAD_LETTER'
  AND ai_triage_summary IS NULL
ORDER BY created_at ASC;
```

---

## 7. Redis Keyspace & TTL Schema

| Key Pattern | Value Type / Format | TTL | Written By | Read By | Purpose |
|---|---|---|---|---|---|
| `idem:{idempotency_key}` | JSON string (`SettleResponse`) | `86400s` (24h) | `api` (`SETEX` after commit) | `api` (`GET` fast-gate) | Instant `<2ms` replay protection for Ghost Timeout retries. |
| `fail_count:partner_bank` | Integer counter | None (reset via `DEL` on `200 OK`) | `worker` (`INCR` on failure, `DEL` on success) | `worker`, `api` (dashboard/incident-brief) | Tracks consecutive partner bank errors to trip circuit breaker. |
| `circuit:partner_bank` | String (`"OPEN"`) | `30s` | `worker` (`SETEX` when `fail_count >= 5`) | `worker`, `api` (dashboard/incident-brief) | Trips circuit breaker to stop hammering a failing partner bank. |
| `metrics:errors:{error_type}` *(optional)* | Integer counter | `3600s` (1h) | `worker` | `api` (`GET /v1/ops/incident-brief`) | Aggregates recent failure counts by category for live anomaly digest. |
