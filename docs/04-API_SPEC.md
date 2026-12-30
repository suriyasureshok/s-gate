# S-Gate: Complete REST API Specification

| Field | Value |
|---|---|
| **Document ID** | `SGATE-API-004` |
| **Version** | `1.0.0` |
| **Base URL (Local)** | `http://localhost:8000` |
| **OpenAPI / Swagger UI** | `GET /docs` |
| **Content Type** | `application/json` |
| **Related Docs** | [01-PRD.md](./01-PRD.md) · [03-DATABASE_SCHEMA.md](./03-DATABASE_SCHEMA.md) · [06-AI_OPS_AND_COMPLIANCE.md](./06-AI_OPS_AND_COMPLIANCE.md) |

---

## 1. Common Conventions

### 1.1 Headers

| Header | Required | Applies To | Description |
|---|---|---|---|
| `Content-Type` | Yes (`POST`) | All `POST` routes | Must be `application/json`. |
| `Idempotency-Key` | **Yes** | `POST /v1/settle` | Client-generated unique string (e.g., `req_998877`, UUIDv4). Max length `100` chars. |
| `X-Trace-ID` | Optional | All routes | If omitted, API generates a UUID `trace_id` and echoes it in the response and DB records. |

### 1.2 Monetary Formatting Rule
* Monetary values in request/response JSON must be serialized as fixed-point decimal strings (recommended, e.g. `"5000.00"`) or Pydantic `Decimal` values with at most 2 decimal places (`gt=0`). Never use floating-point rounding inside business logic.

### 1.3 Standard Error Envelope

```json
{
  "error": {
    "code": "IDEMPOTENCY_CONFLICT",
    "message": "A request with this Idempotency-Key is currently being processed.",
    "trace_id": "tr_8f3e1a2b-4c5d-6e7f-8a9b-0c1d2e3f4a5b"
  }
}
```

### 1.4 HTTP Status Code Matrix

| Status | Meaning | Typical Trigger |
|---|---|---|
| `200 OK` | Request succeeded (or idempotent Redis replay hit) | Normal settlement, cache hit, triage/dashboard/resolution success |
| `400 Bad Request` | Invalid request semantics | Missing `Idempotency-Key`, invalid `from_account`/`to_account`, same sender & receiver |
| `404 Not Found` | Resource missing | `event_id` not found in `POST /v1/ops/resolve-dlq/{event_id}` |
| `409 Conflict` | Concurrent duplicate or invalid state transition | In-flight `PROCESSING` duplicate key, or resolving a non-`DEAD_LETTER` event |
| `422 Unprocessable Entity` | Validation or balance invariant failure | `amount <= 0`, insufficient sender balance (`balance < amount`) |
| `500 Internal Server Error` | Unexpected server/simulator error | Partner simulator `?fail_mode=500` or unhandled DB outage |
| `503 Service Unavailable` | Downstream partner temporarily unavailable | Optional partner simulator outage simulation |

---

## 2. Endpoint Index

| Method | Path | Purpose | Lane |
|---|---|---|---|
| `GET` | `/health` | Container liveness & dependency health check (PostgreSQL + Redis) | Edge |
| `POST` | `/v1/settle` | Submit an idempotent settlement transfer | Hot Path |
| `POST` | `/mock-partner-bank` | Controllable downstream partner simulator with chaos toggles | Settlement Path |
| `POST` | `/v1/ops/triage-dlq` | Run PII-masked AI triage on untriaged `DEAD_LETTER` rows | AI Ops |
| `POST` | `/v1/ops/resolve-dlq/{event_id}` | Execute closed-loop DLQ recovery (**Replay** or **Compensating Refund**) | AI Ops / Recovery |
| `GET` | `/v1/ops/incident-brief` | Live AI anomaly digest combining Redis metrics + recent DLQ rows | AI Ops |
| `GET` | `/v1/ops/dashboard` | Operational state snapshot (counts, circuit state, triage summaries) | Ops |
| `GET` | `/docs` | Interactive FastAPI Swagger UI | Tooling |

---

## 3. Detailed Endpoint Specifications

### 3.1 `GET /health`

Verifies API process liveness and live connectivity to PostgreSQL and Redis.

**Response `200 OK`:**
```json
{
  "status": "ok",
  "postgres": "connected",
  "redis": "connected"
}
```

---

### 3.2 `POST /v1/settle`

Submits a settlement transfer between two accounts. Protected by Redis fast-gate idempotency, PostgreSQL `UNIQUE` constraint, alphabetical row locking, and atomic Transactional Outbox emission.

**Required Header:**
```http
Idempotency-Key: req_998877
```

**Request Body:**
```json
{
  "from_account": "ACC_MERCHANT_01",
  "to_account": "ACC_VENDOR_99",
  "amount": "5000.00"
}
```

| Field | Type | Constraints | Description |
|---|---|---|---|
| `from_account` | `string` | Required, max 50 | Existing sender account ID in `accounts`. |
| `to_account` | `string` | Required, max 50, `!= from_account` | Existing receiver account ID in `accounts`. |
| `amount` | `Decimal` | Required, `> 0`, 2 decimal places | Transfer amount in INR (`₹`). |

**Execution Flow:**
1. Validate `Idempotency-Key` header exists (else `400`).
2. `GET idem:{key}` in Redis:
   * **Hit:** Return cached JSON immediately (`200 OK`, `<2ms`, add header `X-Idempotent-Replay: true`).
3. **Miss:** Execute PostgreSQL ACID transaction:
   * `INSERT transactions (status='PROCESSING')` → on `UniqueViolationError`, return `409 Conflict`.
   * Lock `accounts` with `ORDER BY account_id ASC FOR UPDATE`.
   * Verify both accounts exist (`400`/`404` if missing) and sender `balance >= amount` (`422` if insufficient).
   * Debit sender, credit receiver using `Decimal`.
   * Update `transactions` to `status='ACCEPTED'` + store `response_payload`.
   * Insert `outbox_events` with `status='PENDING'`.
   * `COMMIT`.
4. `SETEX idem:{key} 86400 <response_json>` in Redis.
5. Return `200 OK`.

**Response `200 OK`:**
```json
{
  "tx_id": "c7a1f3b2-9d4e-4f1a-8b2c-1234567890ab",
  "event_id": "e4d2c1b0-5a6b-4c7d-8e9f-0987654321fe",
  "trace_id": "tr_998877",
  "idempotency_key": "req_998877",
  "from_account": "ACC_MERCHANT_01",
  "to_account": "ACC_VENDOR_99",
  "amount": "5000.00",
  "status": "ACCEPTED",
  "outbox_status": "PENDING",
  "created_at": "2026-12-29T16:55:00Z"
}
```

**Conflict Response `409 Conflict` (In-Flight Duplicate):**
```json
{
  "error": {
    "code": "IDEMPOTENCY_CONFLICT",
    "message": "A transaction with Idempotency-Key 'req_998877' is already in progress.",
    "trace_id": "tr_998877"
  }
}
```

---

### 3.3 `POST /mock-partner-bank`

Controllable downstream Core Banking / Partner Settlement API simulator invoked by `app/worker.py`. Supports chaos injection via query parameter.

**Query Parameters:**

| Parameter | Values | Behavior |
|---|---|---|
| `fail_mode` | *(omitted)* / `none` | Returns `200 OK` (`{"status": "SETTLED", "bank_ref": "IOB_..."}`). |
| `fail_mode` | `500` | Returns `500 Internal Server Error` (`ERR_PARTNER_OUTAGE`). |
| `fail_mode` | `timeout` | Sleeps `> 3.5s` to trigger worker `httpx` `3.0s` timeout. |
| `fail_mode` | `invalid_account` | Returns `422` (`ERR_INVALID_ACCOUNT`) simulating a permanent client/account rejection. |

**Request Body (from Worker):**
```json
{
  "event_id": "e4d2c1b0-5a6b-4c7d-8e9f-0987654321fe",
  "tx_id": "c7a1f3b2-9d4e-4f1a-8b2c-1234567890ab",
  "trace_id": "tr_998877",
  "from_account": "ACC_MERCHANT_01",
  "to_account": "ACC_VENDOR_99",
  "amount": "5000.00"
}
```

**Success Response `200 OK`:**
```json
{
  "status": "SETTLED",
  "partner": "IOB_MOCK",
  "bank_ref": "IOB_20261229_884422",
  "tx_id": "c7a1f3b2-9d4e-4f1a-8b2c-1234567890ab"
}
```

---

### 3.4 `POST /v1/ops/triage-dlq`

Fetches untriaged `DEAD_LETTER` events (`ai_triage_summary IS NULL`), masks PII via `mask_pii()`, calls Gemini (or `MOCK_MODE`), persists the structured JSON into `outbox_events.ai_triage_summary`, and returns the audit report.

**Optional Query Parameter:**
* `limit` (int, default `20`, max `100`): Maximum untriaged DLQ rows to process in one call.

**Response `200 OK`:**
```json
{
  "mode": "MOCK_MODE",
  "triaged_count": 1,
  "results": [
    {
      "event_id": "e4d2c1b0-5a6b-4c7d-8e9f-0987654321fe",
      "tx_id": "c7a1f3b2-9d4e-4f1a-8b2c-1234567890ab",
      "trace_id": "tr_998877",
      "ai_triage_summary": {
        "failure_category": "DOWNSTREAM_OUTAGE",
        "is_safe_to_replay": true,
        "root_cause_summary": "The downstream partner bank returned repeated HTTP 500 errors until all 3 retry attempts were exhausted. No account mismatch or payload schema defect was detected.",
        "compliance_audit_note": "Audit confirmed settlement paused safely in DEAD_LETTER with funds reserved locally and zero funds lost or double-debited."
      }
    }
  ]
}
```

---

### 3.5 `POST /v1/ops/resolve-dlq/{event_id}`

Executes closed-loop recovery for a `DEAD_LETTER` event based on its AI triage verdict (or optional explicit override).

**Path Parameter:**
* `event_id` (`UUID`, required): ID of the `outbox_events` row.

**Optional Request Body:**
```json
{
  "override_action": null
}
```
* Allowed values for `override_action`: `null` (use `ai_triage_summary.is_safe_to_replay`), `"REPLAY"`, or `"REFUND"`.

**Behavior:**
1. Verify event exists (`404` if not) and `status == 'DEAD_LETTER'` (`409` otherwise).
2. Determine path:
   * **Path A — Replay (`is_safe_to_replay: true` or `"REPLAY"`):** Reset `outbox_events` to `status='PENDING'`, `retry_count=0`, `next_retry_at=NOW()`. Original `transactions` row stays `ACCEPTED`.
   * **Path B — Compensating Refund (`is_safe_to_replay: false` or `"REFUND"`):** Atomically mark original `transactions` row `REVERSED`, reverse balances alphabetically, insert separate refund ledger entry (`idempotency_key = 'refund:{tx_id}'`), and record reversal notification payload.

**Response `200 OK` (Path A — Replay):**
```json
{
  "event_id": "e4d2c1b0-5a6b-4c7d-8e9f-0987654321fe",
  "tx_id": "c7a1f3b2-9d4e-4f1a-8b2c-1234567890ab",
  "resolution_action": "REPLAY",
  "tx_status": "ACCEPTED",
  "outbox_status": "PENDING",
  "message": "Event re-queued for settlement delivery."
}
```

**Response `200 OK` (Path B — Compensating Refund):**
```json
{
  "event_id": "e4d2c1b0-5a6b-4c7d-8e9f-0987654321fe",
  "tx_id": "c7a1f3b2-9d4e-4f1a-8b2c-1234567890ab",
  "refund_tx_id": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d",
  "resolution_action": "COMPENSATING_REFUND",
  "tx_status": "REVERSED",
  "refund_amount": "5000.00",
  "message": "Compensating refund credited back to original sender and reversal notification recorded."
}
```

---

### 3.6 `GET /v1/ops/incident-brief`

Aggregates Redis error metrics (`fail_count:partner_bank`, `circuit:partner_bank`) and recent `DEAD_LETTER` records into a prioritized operations digest answering: *"What is breaking right now across partner banks, and what should operations do first?"*

**Response `200 OK`:**
```json
{
  "mode": "MOCK_MODE",
  "generated_at": "2026-12-29T17:02:00Z",
  "circuit_status": "OPEN",
  "consecutive_partner_failures": 5,
  "dead_letter_count": 3,
  "severity": "HIGH",
  "executive_summary": "Partner bank IOB is experiencing a transient outage; circuit breaker is OPEN to protect gateway DB pools.",
  "recommended_actions": [
    "Wait for circuit:partner_bank (30s TTL) to close and confirm partner health before replaying DLQ items.",
    "Replay the 2 events categorized as DOWNSTREAM_OUTAGE.",
    "Execute compensating refunds for 1 event categorized as CLIENT_SCHEMA_ERROR."
  ]
}
```

---

### 3.7 `GET /v1/ops/dashboard`

Returns a real-time operational snapshot from PostgreSQL and Redis for live monitoring and demo verification.

**Response `200 OK`:**
```json
{
  "circuit_breaker": {
    "key": "circuit:partner_bank",
    "status": "CLOSED",
    "fail_count": 0,
    "ttl_seconds": -2
  },
  "transaction_counts": {
    "PROCESSING": 0,
    "ACCEPTED": 12,
    "FAILED": 0,
    "REVERSED": 1
  },
  "outbox_counts": {
    "PENDING": 0,
    "IN_PROGRESS": 0,
    "SETTLED": 11,
    "DEAD_LETTER": 1
  },
  "total_system_balance": "105000.00",
  "dlq_summaries": [
    {
      "event_id": "e4d2c1b0-5a6b-4c7d-8e9f-0987654321fe",
      "trace_id": "tr_998877",
      "retry_count": 3,
      "last_error": "HTTP 500: ERR_PARTNER_OUTAGE",
      "ai_triage_summary": {
        "failure_category": "DOWNSTREAM_OUTAGE",
        "is_safe_to_replay": true,
        "root_cause_summary": "...",
        "compliance_audit_note": "..."
      }
    }
  ]
}
```
