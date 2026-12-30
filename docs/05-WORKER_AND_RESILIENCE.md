# S-Gate: Background Worker & Resilience Engine Specification

| Field | Value |
|---|---|
| **Document ID** | `SGATE-WRK-005` |
| **Version** | `1.0.0` |
| **Module** | `app/worker.py` |
| **Related Docs** | [01-PRD.md](./01-PRD.md) · [02-ARCHITECTURE.md](./02-ARCHITECTURE.md) · [03-DATABASE_SCHEMA.md](./03-DATABASE_SCHEMA.md) |

---

## 1. Responsibilities

`app/worker.py` is the asynchronous settlement engine that drains `outbox_events` (`status = 'PENDING'`) and delivers instructions to `PARTNER_BANK_URL`. It operates independently of FastAPI so slow or unavailable partner banks can **never** exhaust API worker threads or hold PostgreSQL locks during outbound HTTP calls.

Key guarantees:
* **Zero held DB locks during HTTP I/O** (`SKIP LOCKED` + immediate `IN_PROGRESS` commit).
* **Bounded outbound latency** (`httpx.Timeout(3.0)`).
* **Circuit breaker protection** (`circuit:partner_bank` in Redis).
* **Exponential backoff with jitter** to prevent thundering-herd retries.
* **Dead Letter Queue (DLQ) escalation** after `MAX_RETRIES = 3`.
* **Graceful drain on `SIGTERM` / `SIGINT`** within `stop_grace_period: 15s`.

---

## 2. Configuration Constants

| Parameter | Env Variable | Default | Rationale |
|---|---|---|---|
| Poll Interval | `POLL_INTERVAL_MS` | `500` ms | Sub-second settlement pickup without busy-waiting PostgreSQL. |
| Batch Size | `BATCH_SIZE` | `10` rows | Caps in-flight memory and lets worker drain cleanly within `15s`. |
| Circuit Sleep | *(constant)* | `5.0` s | Avoids polling DB while partner bank circuit breaker is `OPEN`. |
| Partner Timeout | `PARTNER_TIMEOUT_SEC` | `3.0` s | Prevents slow partner responses from tying up worker coroutines. |
| Max Retries | `MAX_RETRIES` | `3` | Balances transient recovery with fast DLQ escalation. |
| Failure Threshold | `CIRCUIT_FAILURE_THRESHOLD` | `5` | Consecutive failures required to trip `circuit:partner_bank`. |
| Circuit Open TTL | `CIRCUIT_OPEN_TTL_SEC` | `30` s | Cooldown window before allowing probe traffic. |

---

## 3. Core Poll Loop Algorithm

```python
# Pseudocode specification for app/worker.py
while not shutdown_event.is_set():
    # 1. Check Circuit Breaker
    if await redis.get("circuit:partner_bank") == "OPEN":
        logger.info("circuit_open_skipping_poll", ttl=await redis.ttl("circuit:partner_bank"))
        await asyncio.sleep(5.0)
        continue

    # 2. Claim up to 10 due rows & IMMEDIATELY release DB lock
    batch = await claim_pending_events(pool, limit=BATCH_SIZE)
    if not batch:
        await asyncio.sleep(POLL_INTERVAL_MS / 1000.0)
        continue

    # 3. Process batch (no DB locks held during HTTP calls)
    async with httpx.AsyncClient(timeout=PARTNER_TIMEOUT_SEC) as client:
        for event in batch:
            await deliver_event(client, pool, redis, event)
```

### 3.1 Batch Claim SQL (Atomic Claim & Lock Release)

```sql
UPDATE outbox_events
SET status = 'IN_PROGRESS'
WHERE event_id IN (
    SELECT event_id
    FROM outbox_events
    WHERE status = 'PENDING'
      AND next_retry_at <= NOW()
    ORDER BY next_retry_at ASC, created_at ASC
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)
RETURNING event_id, tx_id, trace_id, payload, retry_count;
```

* Multiple worker replicas can run safely side-by-side without duplicate claims thanks to `FOR UPDATE SKIP LOCKED`.
* Ordering by `(next_retry_at ASC, created_at ASC)` matches the partial index `idx_outbox_poll`.

---

## 4. Circuit Breaker State Machine (`circuit:partner_bank`)

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> CLOSED: HTTP 200 OK (DEL fail_count:partner_bank)
    CLOSED --> CLOSED: Failure & fail_count < 5 (INCR fail_count)
    CLOSED --> OPEN: Consecutive failures >= 5 (SETEX circuit:partner_bank OPEN 30)
    OPEN --> OPEN: Worker sleeps 5s and skips polling
    OPEN --> CLOSED: 30s TTL expires (key vanishes; next poll probes partner)
```

| Event | Redis Operation | Effect |
|---|---|---|
| Partner returns `200 OK` | `DEL fail_count:partner_bank` | Clears consecutive error streak. |
| Partner fails (5xx / timeout / error) | `count = INCR fail_count:partner_bank` | Increments failure counter. |
| `count >= 5` | `SETEX circuit:partner_bank 30 "OPEN"` | Trips breaker for `30s`, halting all DB polling. |
| TTL expires | *(automatic)* | Breaker implicitly returns to `CLOSED` (probe mode). First success resets `fail_count`; another failure immediately re-trips if `count >= 5`. |

---

## 5. Exponential Backoff, Jitter & DLQ Escalation

### 5.1 Backoff Formula

$$\text{delay\_seconds} = 2^{\text{retry\_count}} + \text{Uniform}(0.1, 0.5)$$

### 5.2 Retry Schedule Table

| Attempt # | Current `retry_count` | Outcome | Delay Before Next Attempt | Next Status |
|---|---|---|---|---|
| 1 | `0` | Fail | `2^0 + jitter` = `1.1s – 1.5s` | `PENDING` (`retry_count = 1`) |
| 2 | `1` | Fail | `2^1 + jitter` = `2.1s – 2.5s` | `PENDING` (`retry_count = 2`) |
| 3 | `2` | Fail | `2^2 + jitter` = `4.1s – 4.5s` | `PENDING` (`retry_count = 3`) |
| 4 (Exhausted) | `3` (`>= MAX_RETRIES`) | Fail | *(none)* | **`DEAD_LETTER`** (`last_error` saved) |

> **Permanent Client Rejections (e.g., `HTTP 422 ERR_INVALID_ACCOUNT`):** When simulating `?fail_mode=invalid_account`, the worker should optionally fast-fail directly to `DEAD_LETTER` without wasting retries (or exhaust retries with `last_error = "HTTP 422: ERR_INVALID_ACCOUNT"`). Either way, the AI Triage Agent classifies it as `CLIENT_SCHEMA_ERROR` with `is_safe_to_replay: false`.

---

## 6. Crash Recovery & Stale `IN_PROGRESS` Handling

Because `docker kill` terminates the worker immediately (unlike `SIGTERM`), an event already marked `IN_PROGRESS` can be left stranded if the container died between claiming and committing the HTTP outcome.

* **Normal Shutdown (`SIGTERM` / `SIGINT`):** Handled gracefully by `shutdown_event`. Worker finishes its active batch and writes `SETTLED` / `PENDING` / `DEAD_LETTER` before exiting.
* **Hard Crash (`SIGKILL` / `docker kill`):** On worker startup (or periodically), run a **stale-lease reaper** query before entering the main poll loop:
  ```sql
  -- Optional startup/periodic safety check for rows orphaned by hard kill
  UPDATE outbox_events
  SET status = 'PENDING', next_retry_at = NOW()
  WHERE status = 'IN_PROGRESS'
    AND created_at < NOW() - INTERVAL '30 seconds';
  ```
  *(Note: For exactness in high-throughput production systems, add an `updated_at` column updated on `IN_PROGRESS` claim so the reaper checks `updated_at` rather than `created_at`.)*

---

## 7. Graceful Shutdown Sequence (`SIGTERM` / `SIGINT`)

1. Register signal handlers for `signal.SIGTERM` and `signal.SIGINT` inside `main()`.
2. Handler sets `shutdown_event.set()` (non-blocking).
3. Poll loop checks `shutdown_event.is_set()` **before** claiming a new batch.
4. Any currently executing batch completes its HTTP calls and commits final row states to PostgreSQL.
5. `finally` block cleanly closes `asyncpg` pool and `redis` client.
6. Process exits with code `0` well before Docker's `stop_grace_period: 15s` expires.

---

## 8. Structured Logging & Observability Contract

Every log line emitted by `app/worker.py` must be structured (JSON or key-value) and include `trace_id` so the AI Triage Agent can retrieve the last 5 system logs tied to a failed event:

| Field | Example | Purpose |
|---|---|---|
| `timestamp` | `2026-12-29T16:55:04Z` | Chronological ordering |
| `level` | `INFO` / `WARNING` / `ERROR` | Log severity |
| `service` | `worker` | Service identifier |
| `event` | `partner_call_failed` | Machine-parseable event name |
| `event_id` | `e4d2c1b0-...` | Outbox row identifier |
| `tx_id` | `c7a1f3b2-...` | Parent transaction identifier |
| `trace_id` | `tr_998877` | Correlation ID linking API + worker + AI triage |
| `retry_count` | `2` | Current retry attempt |
| `latency_ms` | `3002` | Outbound HTTP call duration |
| `error` | `httpx.ReadTimeout` | Concise error summary |
